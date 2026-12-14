import copy
import os
import socket
import ssl
import subprocess
import sys
import time
from functools import wraps

import grpc
import pytest

from control.cephutils import CephUtils
from control.cli import main as cli
from control.cli import main_test as cli_test
from control.proto import gateway_pb2_grpc as pb2_grpc
from control.server import GatewayServer

kmip = pytest.importorskip("kmip")
from kmip import enums  # noqa: E402
from kmip.pie import client  # noqa: E402
from kmip.pie import objects  # noqa: E402

image1 = "enc_test_image1"
image2 = "enc_test_image2"
pool = "rbd"
subsystem1 = "nqn.2016-06.io.spdk:cnode1"
group_name = "GROUPNAME"
kmip_dir_prefix = "/tmp/kmip/"
kmip_dir1 = ""
kmip_addr = "127.0.0.1"
kmip_port = 5700
kmip_key_ids = {}
kmip_server_name1 = "blabla"


def _install_ssl_wrap_socket_compat():
    if hasattr(ssl, "wrap_socket"):
        return

    @wraps(ssl.SSLContext.wrap_socket)
    def _wrap_socket(sock, keyfile=None, certfile=None, server_side=False,
                     cert_reqs=ssl.CERT_NONE, ssl_version=ssl.PROTOCOL_TLS,
                     ca_certs=None, do_handshake_on_connect=True,
                     suppress_ragged_eofs=True, ciphers=None):
        if ssl_version in (None, ssl.PROTOCOL_TLS):
            protocol = ssl.PROTOCOL_TLS_SERVER if server_side else getattr(
                ssl, "PROTOCOL_TLS_CLIENT", ssl.PROTOCOL_TLS
            )
        else:
            protocol = ssl_version

        context = ssl.SSLContext(protocol)
        # Only set minimum_version for generic TLS protocols, not for specific versions
        if hasattr(context, "minimum_version") and ssl_version in (None, ssl.PROTOCOL_TLS):
            context.minimum_version = ssl.TLSVersion.TLSv1_2

        if hasattr(context, "check_hostname"):
            context.check_hostname = False

        context.verify_mode = cert_reqs
        if ca_certs:
            context.load_verify_locations(ca_certs)
        if certfile:
            context.load_cert_chain(certfile=certfile, keyfile=keyfile)
        if ciphers:
            context.set_ciphers(ciphers)
        return context.wrap_socket(
            sock,
            server_side=server_side,
            do_handshake_on_connect=do_handshake_on_connect,
            suppress_ragged_eofs=suppress_ragged_eofs,
        )

    ssl.wrap_socket = _wrap_socket


_install_ssl_wrap_socket_compat()


def start_kmip_server_endpoint(base_dir, addr, port, create_cert):
    """Sets up a KMIP server endpoint"""
    certs_dir = os.path.join(base_dir, "certs")
    required_certs = ("ca_cert.pem", "client_cert.pem", "client_key.pem",
                      "server_cert.pem", "server_key.pem")
    missing = any(not os.path.exists(os.path.join(certs_dir, f)) for f in required_certs)
    if create_cert or missing:
        setup_path = os.path.join(".", "tests", "kmip", "setup_kmip_test.sh")
        subprocess.run([setup_path, base_dir], check=True,
                       capture_output=True, text=True)
    srvr_path = os.path.join(".", "tests", "kmip", "dummy_kmip_server.py")

    # Start server process
    proc = subprocess.Popen(
        [
            sys.executable,
            srvr_path,
            '--address', addr,
            '--port', str(port),
            '--base-dir', base_dir
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        bufsize=1
    )

    # Wait for server to start and verify it's listening
    max_retries = 30  # 30 seconds total
    for _ in range(max_retries):
        time.sleep(1)
        try:
            # Try to connect to verify server is up
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.settimeout(1)
            result = sock.connect_ex((addr, port))
            sock.close()
            if result == 0:
                print(f"KMIP server started successfully on {addr}:{port}")
                return proc
        except Exception:
            pass

        # Check if process crashed
        if proc.poll() is not None:
            stdout, _ = proc.communicate()
            raise RuntimeError(
                f"KMIP server failed to start on {addr}:{port}. "
                f"Output:\n{stdout}"
            )

    # Timeout - kill process and raise error
    proc.kill()
    stdout, _ = proc.communicate()
    raise RuntimeError(
        f"KMIP server did not start within {max_retries} seconds "
        f"on {addr}:{port}. Output:\n{stdout}"
    )


def add_key_to_kmip_server_endpoint(base_dir, addr, port, val):
    """Add a key to a KMIP server endpoint and returns its id"""

    key = f"{base_dir}_{addr}_{port}_{val}"
    # If the key was already added return the existing id
    sec_id = kmip_key_ids.get(key)
    if sec_id:
        return sec_id

    kmip_client = client.ProxyKmipClient(hostname=addr, port=port,
                                         cert=os.path.join(base_dir, "client_cert.pem"),
                                         key=os.path.join(base_dir, "client_key.pem"),
                                         ca=os.path.join(base_dir, "ca_cert.pem"))

    kmip_client.open()
    secret = objects.SecretData(val.encode(),
                                enums.SecretDataType.PASSWORD,
                                masks=[enums.CryptographicUsageMask.DERIVE_KEY])
    sec_id = kmip_client.register(secret)
    kmip_client.activate(sec_id)
    kmip_client.close()
    kmip_key_ids[key] = sec_id
    return sec_id


@pytest.fixture(scope="module")
def gateway(config):
    """Sets up a Gateway"""
    global kmip_dir1
    nameA = "GatewayAA"
    configA = copy.deepcopy(config)
    configA.config["gateway"]["name"] = nameA
    configA.config["gateway"]["override_hostname"] = nameA
    configA.config["spdk"]["rpc_socket_name"] = f"spdk_{nameA}.sock"
    configA.config["gateway-logs"]["log_level"] = "debug"
    configA.config["gateway"]["group"] = group_name
    configA.config["kmip"]["cert_dir"] = kmip_dir_prefix + "{server_name}/certs"
    if os.cpu_count() >= 4:
        configA.config["spdk"]["tgt_cmd_extra_args"] = "--lcores (0-1)"
    else:
        configA.config["spdk"]["tgt_cmd_extra_args"] = "--disable-cpumask-locks"
    addr = configA.get("gateway", "addr")
    port = configA.getint("gateway", "port")

    kmip_dir1 = os.path.join(kmip_dir_prefix, kmip_server_name1)
    start_kmip_server_endpoint(kmip_dir1, kmip_addr, kmip_port, True)
    kmip_dir1 = os.path.join(kmip_dir1, "certs")
    ceph_utils = CephUtils(configA)
    with GatewayServer(configA) as gateway:
        gateway.gw_logger_object.set_log_level("debug")
        ceph_utils.execute_ceph_monitor_command(
            "{" + f'"prefix":"nvme-gw create", "id": "{nameA}", "pool": "{pool}", '
            f'"group": "{group_name}"' + "}"
        )
        gateway.serve()

        channel = grpc.insecure_channel(f"{addr}:{port}")
        pb2_grpc.GatewayStub(channel)
        yield gateway.gateway_rpc

        gateway.server.stop(grace=1)
        gateway.gateway_rpc.gateway_state.delete_state()


@pytest.fixture(scope="module")
def gateway_no_unmap_ignore(config):
    """Sets up a Gateway"""
    nameB = "GatewayBB"
    configB = copy.deepcopy(config)
    configB.config["gateway"]["name"] = nameB
    configB.config["gateway"]["override_hostname"] = nameB
    configB.config["spdk"]["rpc_socket_name"] = f"spdk_{nameB}.sock"
    configB.config["gateway-logs"]["log_level"] = "debug"
    configB.config["gateway"]["group"] = group_name
    configB.config["kmip"]["cert_dir"] = kmip_dir_prefix + "{server_name}/certs"
    if os.cpu_count() >= 4:
        configB.config["spdk"]["tgt_cmd_extra_args"] = "--lcores (2-3)"
    else:
        configB.config["spdk"]["tgt_cmd_extra_args"] = "--disable-cpumask-locks"
    addr = configB.get("gateway", "addr")
    port = configB.getint("gateway", "port") + 2
    discPort = configB.getint("discovery", "port") + 1
    configB.config["gateway"]["port"] = str(port)
    configB.config["discovery"]["port"] = str(discPort)
    configB.config["gateway"]["ignore_unmap_for_encrypted"] = "False"

    ceph_utils = CephUtils(configB)
    with GatewayServer(configB) as gateway:
        gateway.gw_logger_object.set_log_level("debug")
        ceph_utils.execute_ceph_monitor_command(
            "{" + f'"prefix":"nvme-gw create", "id": "{nameB}", "pool": "{pool}", '
            f'"group": "{group_name}"' + "}"
        )
        gateway.serve()

        channel = grpc.insecure_channel(f"{addr}:{port}")
        pb2_grpc.GatewayStub(channel)
        yield gateway.gateway_rpc

        gateway.server.stop(grace=1)
        gateway.gateway_rpc.gateway_state.delete_state()


def test_create_resources(caplog, gateway):
    caplog.clear()
    cli(["subsystem", "add", "--subsystem", subsystem1, "--no-group-append"])
    assert f"Adding subsystem {subsystem1}: Successful" in caplog.text
    caplog.clear()
    cli(["namespace", "add", "--subsystem", subsystem1, "--rbd-pool", pool,
         "--rbd-image", image1, "--size", "16MB", "--rbd-create-image"])
    assert f"Adding namespace 1 to {subsystem1}: Successful" in caplog.text


def test_add_kmip_server_endpoint(caplog, gateway):
    caplog.clear()
    cli(["subsystem", "add_kmip_server_endpoint", "--subsystem", subsystem1,
         "--address", kmip_addr, "--port", str(kmip_port),
         "--server-name", kmip_server_name1])
    assert f"Adding an endpoint, with address {kmip_addr}:{kmip_port}, to KMIP server " \
           f"{kmip_server_name1} on subsystem {subsystem1}: Successful" in caplog.text


def test_create_with_encryption(caplog, gateway):
    key_id = add_key_to_kmip_server_endpoint(kmip_dir1, kmip_addr, kmip_port, "bla")
    caplog.clear()
    cli(["namespace", "add", "--subsystem", subsystem1, "--rbd-pool", pool,
         "--rbd-data-pool", pool, "--rbd-image", image2, "--size", "16MB",
         "--rbd-create-image", "--encryption-format", "luks1",
         "--key-id", key_id])
    assert f"Adding namespace 2 to {subsystem1}: Successful" in caplog.text
    assert f'encryption_entries: [(format: luks1, key id: {key_id})], ' \
           f'encryption_algorithm: no_algorithm, context: <' in caplog.text


def test_ignore_unmap(caplog, gateway):
    caplog.clear()
    ns_list = cli_test(["--format", "json", "namespace", "list", "--subsystem", subsystem1])
    assert ns_list is not None
    assert ns_list.status == 0
    assert len(ns_list.namespaces) == 2
    assert ns_list.namespaces[0].nsid == 1
    assert not ns_list.namespaces[0].ignore_unmap_for_encrypted
    bdev = ns_list.namespaces[0].bdev_name
    assert f"Unmap supported for bdev {bdev}" in caplog.text
    assert ns_list.namespaces[1].nsid == 2
    assert ns_list.namespaces[1].ignore_unmap_for_encrypted
    bdev = ns_list.namespaces[1].bdev_name
    assert f"Unmap not supported for bdev {bdev}" in caplog.text


def test_supported_io_type(caplog, gateway):
    gw = gateway
    with gw.rpc_lock:
        bdev_list = gw.spdk_rpc_client.bdev_get_bdevs()
    found_images = set()
    for b in bdev_list:
        iotypes = b["supported_io_types"]
        unmap_supported = iotypes["unmap"]
        drv = b["driver_specific"]
        rbdinfo = drv["rbd"]
        imgname = rbdinfo["rbd_name"]
        if imgname in (image1, image2):
            found_images.add(imgname)
            if imgname == image1:
                assert unmap_supported
            elif imgname == image2:
                assert not unmap_supported
    assert found_images == {image1, image2}


def test_ignore_unmap_disabled(caplog, gateway_no_unmap_ignore):
    gw = gateway_no_unmap_ignore
    port = gw.config.config["gateway"]["port"]
    time.sleep(30)
    caplog.clear()
    ns_list = cli_test(["--server-port", port, "--format", "json", "namespace", "list",
                        "--subsystem", subsystem1])
    assert ns_list is not None
    assert ns_list.status == 0
    assert len(ns_list.namespaces) == 2
    assert ns_list.namespaces[0].nsid == 1
    bdev = ns_list.namespaces[0].bdev_name
    assert f"Unmap supported for bdev {bdev}" in caplog.text
    assert not ns_list.namespaces[0].ignore_unmap_for_encrypted
    assert ns_list.namespaces[1].nsid == 2
    bdev = ns_list.namespaces[1].bdev_name
    assert f"Unmap supported for bdev {bdev}" in caplog.text
    assert not ns_list.namespaces[1].ignore_unmap_for_encrypted


def test_supported_io_type_unmap_disabled(caplog, gateway_no_unmap_ignore):
    gw = gateway_no_unmap_ignore
    time.sleep(30)
    with gw.rpc_lock:
        bdev_list = gw.spdk_rpc_client.bdev_get_bdevs()
    found_images = set()
    for b in bdev_list:
        iotypes = b["supported_io_types"]
        unmap_supported = iotypes["unmap"]
        drv = b["driver_specific"]
        rbdinfo = drv["rbd"]
        imgname = rbdinfo["rbd_name"]
        if imgname in (image1, image2):
            found_images.add(imgname)
            assert unmap_supported
    assert found_images == {image1, image2}
