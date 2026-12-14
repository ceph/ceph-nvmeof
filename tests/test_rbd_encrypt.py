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
from control.proto import gateway_pb2 as pb2
from control.proto import gateway_pb2_grpc as pb2_grpc
from control.server import GatewayServer

kmip = pytest.importorskip("kmip")
from kmip import enums  # noqa: E402
from kmip.pie import client  # noqa: E402
from kmip.pie import objects  # noqa: E402

image = "enc_test_image"
image2 = "enc_test_image2"
image3 = "enc_test_image3"
image4 = "enc_test_image4"
image5 = "enc_test_image5"
image6 = "enc_test_image6"
image7 = "enc_test_image7"
image8 = "enc_test_image8"
image9 = "enc_test_image9"
stacked_image = "stacked"
cloned_image = "stacked_cl"
cloned_image2 = "stacked_cl_cl"
pool = "rbd"
subsystem1 = "nqn.2016-06.io.spdk:cnode1"
subsystem2 = "nqn.2016-06.io.spdk:cnode2"
subsystem3 = "nqn.2016-06.io.spdk:cnode3"
subsystem4 = "nqn.2016-06.io.spdk:cnode4"
subsystem5 = "nqn.2016-06.io.spdk:cnode5"
subsystem6 = "nqn.2016-06.io.spdk:cnode6"
group_name = "GROUPNAME"
kmip_dir_prefix = "/tmp/kmip/"
kmip_dir1 = ""
kmip_dir2 = ""
kmip_addr = "127.0.0.1"
kmip_port = 5700
kmip_port2 = 5750
kmip_port3 = 5800
kmip_port4 = 5900
kmip_port5 = 5950
kmip_port6 = 5960
kmip_key_ids = {}
kmip_server_name1 = "blabla"
kmip_server_name2 = "stam"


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


def clear_kmip_server_endpoint_keys_cache(base_dir, addr, port):
    k_list = []
    prefix = f"{base_dir}_{addr}_{port}_"
    for k in list(kmip_key_ids.keys()):
        if k.startswith(prefix):
            k_list.append(k)
    for k in k_list:
        kmip_key_ids.pop(k, None)


def look_for_string_from_file(lines, filename, lookfor):
    assert lookfor in lines
    broken_lines = lines.split("\n")
    for line in broken_lines:
        if lookfor not in line:
            continue
        if f":{filename}:" not in line:
            continue
        return
    raise AssertionError(f"Didn't find \"{lookfor}\" from file {filename} in {broken_lines}")


def wait_for_string(caplog, needle, timeout):
    for _ in range(timeout):
        if needle in caplog.text:
            return
        time.sleep(1)

    raise AssertionError(f"Couldn't find string \"{needle}\" in {timeout} seconds")


@pytest.fixture(scope="module")
def two_gateways(config):
    """Sets up two Gateways"""
    global kmip_dir1, kmip_dir2
    nameA = "GatewayAA"
    nameB = "GatewayBB"
    sockA = f"spdk_{nameA}.sock"
    sockB = f"spdk_{nameB}.sock"
    config.config["gateway-logs"]["log_level"] = "debug"
    config.config["gateway"]["group"] = group_name
    config.config["kmip"]["cert_dir"] = kmip_dir_prefix + "{server_name}/certs"
    addr = config.get("gateway", "addr")
    configA = copy.deepcopy(config)
    configB = copy.deepcopy(config)
    configA.config["gateway"]["name"] = nameA
    configA.config["gateway"]["override_hostname"] = nameA
    configA.config["spdk"]["rpc_socket_name"] = sockA
    if os.cpu_count() >= 4:
        configA.config["spdk"]["tgt_cmd_extra_args"] = "--lcores (0-1)"
    else:
        configA.config["spdk"]["tgt_cmd_extra_args"] = "--disable-cpumask-locks"
    portA = configA.getint("gateway", "port")
    configB.config["gateway"]["name"] = nameB
    configB.config["gateway"]["override_hostname"] = nameB
    configB.config["gateway"]["io_stats_enabled"] = "False"
    configB.config["spdk"]["rpc_socket_name"] = sockB
    portB = portA + 2
    discPortB = configB.getint("discovery", "port") + 1
    configB.config["gateway"]["port"] = str(portB)
    configB.config["discovery"]["port"] = str(discPortB)
    if os.cpu_count() >= 4:
        configB.config["spdk"]["tgt_cmd_extra_args"] = "--lcores (2-3)"
    else:
        configB.config["spdk"]["tgt_cmd_extra_args"] = "--disable-cpumask-locks"

    kmip_dir1 = os.path.join(kmip_dir_prefix, kmip_server_name1)
    kmip_dir2 = os.path.join(kmip_dir_prefix, kmip_server_name2)
    start_kmip_server_endpoint(kmip_dir1, kmip_addr, kmip_port, True)
    start_kmip_server_endpoint(kmip_dir1, kmip_addr, kmip_port2, False)
    start_kmip_server_endpoint(kmip_dir2, kmip_addr, kmip_port3, True)
    start_kmip_server_endpoint(kmip_dir1, kmip_addr, kmip_port4, False)
    start_kmip_server_endpoint(kmip_dir1, kmip_addr, kmip_port5, False)
    start_kmip_server_endpoint(kmip_dir1, kmip_addr, kmip_port6, False)
    kmip_dir1 = os.path.join(kmip_dir1, "certs")
    kmip_dir2 = os.path.join(kmip_dir2, "certs")
    ceph_utils = CephUtils(config)
    gatewayA = GatewayServer(configA)
    gatewayB = GatewayServer(configB)
    ceph_utils.execute_ceph_monitor_command(
        "{" + f'"prefix":"nvme-gw create", "id": "{nameA}", "pool": "{pool}", '
        f'"group": "{group_name}"' + "}"
    )
    ceph_utils.execute_ceph_monitor_command(
        "{" + f'"prefix":"nvme-gw create", "id": "{nameB}", "pool": "{pool}", '
        f'"group": "{group_name}"' + "}"
    )
    gatewayA.serve()
    gatewayB.serve()

    channelA = grpc.insecure_channel(f"{addr}:{portA}")
    stubA = pb2_grpc.GatewayStub(channelA)
    channelB = grpc.insecure_channel(f"{addr}:{portB}")
    stubB = pb2_grpc.GatewayStub(channelB)

    return gatewayA, stubA, gatewayB, stubB


def test_create_resources(caplog, two_gateways):
    caplog.clear()
    cli(["subsystem", "add", "--subsystem", subsystem1, "--no-group-append"])
    assert f"Adding subsystem {subsystem1}: Successful" in caplog.text
    time.sleep(20)


def test_use_encryption_without_kmip_server_endpoint(caplog, two_gateways):
    key_id = add_key_to_kmip_server_endpoint(kmip_dir1, kmip_addr, kmip_port, "bla")
    caplog.clear()
    cli(["namespace", "add", "--subsystem", subsystem1, "--rbd-pool", pool,
         "--rbd-image", image, "--size", "16MB",
         "--rbd-create-image", "--encryption-format", "luks1", "--key-id", key_id])
    assert f"Failure adding namespace to {subsystem1}: No KMIP server endpoints were added " \
           f"to the subsystem but encryption was requested" in caplog.text


def test_add_kmip_server_endpoint_negative_port(caplog, two_gateways):
    caplog.clear()
    rc = 0
    try:
        cli(["subsystem", "add_kmip_server_endpoint", "--subsystem", subsystem1,
             "--server-name", kmip_server_name1,
             "--address", kmip_addr, "--port", "-20"])
    except SystemExit as sysex:
        rc = sysex.code
        pass
    assert rc == 2
    assert "error: Endpoint's port must be positive" in caplog.text


def test_add_kmip_server_endpoint_zero_port(caplog, two_gateways):
    _, stub, _, _ = two_gateways
    caplog.clear()
    rc = 0
    try:
        cli(["subsystem", "add_kmip_server_endpoint", "--subsystem", subsystem1,
             "--server-name", kmip_server_name1,
             "--address", kmip_addr, "--port", "0"])
    except SystemExit as sysex:
        rc = sysex.code
        pass
    assert rc == 2
    assert "error: Endpoint's port must be positive" in caplog.text

    endpoint = pb2.kmip_server_endpoint(address="junk", port=0)
    req = pb2.add_kmip_server_endpoints_req(subsystem_nqn=subsystem1,
                                            server_name=kmip_server_name1,
                                            endpoints=[endpoint])
    caplog.clear()
    stub.add_kmip_server_endpoints(req)
    assert f'Failure adding an endpoint, with address junk:0, to ' \
           f'KMIP server "{kmip_server_name1}" on subsystem {subsystem1}: ' \
           f'Server endpoint\'s port must be between 1 and 65535' in caplog.text


def test_add_kmip_server_endpoint_non_numeric_port(caplog, two_gateways):
    caplog.clear()
    rc = 0
    try:
        cli(["subsystem", "add_kmip_server_endpoint", "--subsystem", subsystem1,
             "--address", kmip_addr, "--server-name", kmip_server_name1,
             "--port", "ABC"])
    except SystemExit as sysex:
        rc = sysex.code
        pass
    assert rc == 2
    assert "error: argument --port/-p: invalid int value: 'ABC'" in caplog.text


def test_add_kmip_server_endpoint_no_endpoints(caplog, two_gateways):
    _, stub, _, _ = two_gateways
    req = pb2.add_kmip_server_endpoints_req(subsystem_nqn=subsystem1,
                                            server_name=kmip_server_name1,
                                            endpoints=[])
    caplog.clear()
    stub.add_kmip_server_endpoints(req)
    assert f'Failure adding endpoints to KMIP server "{kmip_server_name1}" ' \
           f'on subsystem {subsystem1}: ' \
           f'No endpoints were specified' in caplog.text


def test_del_kmip_server_endpoint_negative_port(caplog, two_gateways):
    caplog.clear()
    rc = 0
    try:
        cli(["subsystem", "del_kmip_server_endpoint", "--subsystem", subsystem1,
             "--address", kmip_addr, "--server-name", kmip_server_name1,
             "--port", "-20"])
    except SystemExit as sysex:
        rc = sysex.code
        pass
    assert rc == 2
    assert "error: Endpoint's port must be positive" in caplog.text
    caplog.clear()
    rc = 0
    try:
        cli(["subsystem", "del_kmip_server_endpoint", "--subsystem", subsystem1,
             "--address", kmip_addr, "--server-name", kmip_server_name1,
             "--port", "0"])
    except SystemExit as sysex:
        rc = sysex.code
        pass
    assert rc == 2
    assert "error: Endpoint's port must be positive" in caplog.text


def test_del_kmip_server_endpoint_zero_port(caplog, two_gateways):
    _, stub, _, _ = two_gateways
    caplog.clear()
    rc = 0
    try:
        cli(["subsystem", "del_kmip_server_endpoint", "--subsystem", subsystem1,
             "--server-name", kmip_server_name1,
             "--address", kmip_addr, "--port", "0"])
    except SystemExit as sysex:
        rc = sysex.code
        pass
    assert rc == 2
    assert "error: Endpoint's port must be positive" in caplog.text

    endpoint = pb2.kmip_server_endpoint(address="junk", port=0)
    req = pb2.del_kmip_server_endpoints_req(subsystem_nqn=subsystem1,
                                            server_name=kmip_server_name1,
                                            endpoints=[endpoint])
    caplog.clear()
    stub.del_kmip_server_endpoints(req)
    assert f'Failure deleting endpoint, with address junk:0, from ' \
           f'KMIP server "{kmip_server_name1}" on subsystem {subsystem1}: ' \
           f'Server endpoint\'s port must be between 1 and 65535' in caplog.text


def test_del_kmip_server_endpoint_non_numeric_port(caplog, two_gateways):
    caplog.clear()
    rc = 0
    try:
        cli(["subsystem", "del_kmip_server_endpoint", "--subsystem", subsystem1,
             "--address", kmip_addr,
             "--server-name", kmip_server_name1,
             "--port", "ABC"])
    except SystemExit as sysex:
        rc = sysex.code
        pass
    assert rc == 2
    assert "error: argument --port/-p: invalid int value: 'ABC'" in caplog.text


def test_del_kmip_server_endpoint_no_endpoints(caplog, two_gateways):
    _, stub, _, _ = two_gateways
    req = pb2.del_kmip_server_endpoints_req(subsystem_nqn=subsystem1,
                                            server_name=kmip_server_name1,
                                            endpoints=[])
    caplog.clear()
    stub.del_kmip_server_endpoints(req)
    assert f'Failure deleting endpoints from KMIP server "{kmip_server_name1}" ' \
           f'on subsystem {subsystem1}: ' \
           f'No endpoints were specified' in caplog.text


def test_add_kmip_server_endpoint(caplog, two_gateways):
    caplog.clear()
    cli(["subsystem", "add_kmip_server_endpoint", "--subsystem", subsystem1,
         "--address", kmip_addr,
         "--server-name", kmip_server_name1,
         "--port", str(kmip_port)])
    assert f"Adding an endpoint, with address {kmip_addr}:{kmip_port}, to KMIP server " \
           f"{kmip_server_name1} on subsystem {subsystem1}: Successful" in caplog.text


def test_list_kmip_server_endpoints(caplog, two_gateways):
    caplog.clear()
    cli(["--format", "json", "subsystem", "list_kmip_server_endpoints"])
    assert f'"address": "{kmip_addr}"' in caplog.text
    assert f'"port": {kmip_port}' in caplog.text
    assert f'"server_name": "{kmip_server_name1}"' in caplog.text
    assert '"endpoints": []' not in caplog.text


def test_del_kmip_server_endpoint(caplog, two_gateways):
    caplog.clear()
    cli(["subsystem", "del_kmip_server_endpoint", "--subsystem", subsystem1,
         "--address", kmip_addr,
         "--server-name", kmip_server_name1,
         "--port", str(kmip_port)])
    assert f"Deleting endpoint, with address {kmip_addr}:{kmip_port}, from KMIP server " \
           f"{kmip_server_name1} on subsystem {subsystem1}: Successful" in caplog.text
    look_for_string_from_file(caplog.text, "grpc.py",
                              f"Last endpoint of server \"{kmip_server_name1}\" on "
                              f"subsystem {subsystem1} was deleted.")
    look_for_string_from_file(caplog.text, "cli.py",
                              f"Last endpoint of server \"{kmip_server_name1}\" on "
                              f"subsystem {subsystem1} was deleted.")
    clear_kmip_server_endpoint_keys_cache(kmip_dir1, kmip_addr, kmip_port)
    time.sleep(20)


def test_list_kmip_server_endpoints_after_delete(caplog, two_gateways):
    caplog.clear()
    cli(["--format", "json", "subsystem", "list_kmip_server_endpoints"])
    assert f'"address": "{kmip_addr}"' not in caplog.text
    assert f'"port": {kmip_port}' not in caplog.text
    assert f'"server_name": "{kmip_server_name1}"' not in caplog.text
    assert '"endpoints": []' in caplog.text


def test_use_encryption_after_kmip_server_endpoint_deletion(caplog, two_gateways):
    key_id = add_key_to_kmip_server_endpoint(kmip_dir1, kmip_addr, kmip_port, "bla")
    caplog.clear()
    cli(["namespace", "add", "--subsystem", subsystem1, "--rbd-pool", pool,
         "--rbd-image", image, "--size", "16MB",
         "--rbd-create-image", "--encryption-format", "luks1", "--key-id", key_id])
    assert f"Failure adding namespace to {subsystem1}: No KMIP server endpoints were added " \
           f"to the subsystem but encryption was requested" in caplog.text


def test_re_add_kmip_server_endpoint_after_deletion(caplog, two_gateways):
    caplog.clear()
    cli(["subsystem", "add_kmip_server_endpoint", "--subsystem", subsystem1, "--address", kmip_addr,
         "--server-name", kmip_server_name1,
         "--port", str(kmip_port)])
    assert f"Adding an endpoint, with address {kmip_addr}:{kmip_port}, to KMIP server " \
           f"{kmip_server_name1} on subsystem {subsystem1}: Successful" in caplog.text


def test_re_add_kmip_server_endpoint(caplog, two_gateways):
    caplog.clear()
    rc = cli(["subsystem", "add_kmip_server_endpoint", "--subsystem", subsystem1,
              "--address", kmip_addr,
              "--server-name", kmip_server_name1,
              "--port", str(kmip_port)])
    assert rc == 0
    assert f"The endpoint, with address {kmip_addr}:{kmip_port}, was not added to KMIP server " \
           f"{kmip_server_name1} on subsystem {subsystem1} as it's already there" in caplog.text


def test_add_kmip_server_endpoint_default_port(caplog, two_gateways):
    _, stub, _, _ = two_gateways
    caplog.clear()
    cli(["subsystem", "add_kmip_server_endpoint", "--subsystem", subsystem1,
         "--server-name", kmip_server_name1,
         "--address", "junk"])
    assert f"Adding an endpoint, with address junk, to KMIP server " \
           f"{kmip_server_name1} on subsystem {subsystem1}: Successful" in caplog.text
    assert f"KMIP server {kmip_server_name1} endpoint's port wasn't specified, will use " \
           f"default port 5696" in caplog.text
    caplog.clear()
    cli(["subsystem", "list_kmip_server_endpoints"])
    assert kmip_addr in caplog.text
    assert str(kmip_port) in caplog.text
    assert "junk" in caplog.text
    assert "5696" in caplog.text
    assert kmip_server_name1 in caplog.text

    endpoint = pb2.kmip_server_endpoint(address="junk")
    req = pb2.add_kmip_server_endpoints_req(subsystem_nqn=subsystem1,
                                            server_name=kmip_server_name1,
                                            endpoints=[endpoint])
    caplog.clear()
    ret = stub.add_kmip_server_endpoints(req)
    assert ret.status == 0
    assert f"KMIP server {kmip_server_name1} endpoint's port wasn't specified, will use " \
           f"default port 5696" in caplog.text
    assert f"The endpoint, with address junk:5696, was not added to KMIP server " \
           f"{kmip_server_name1} on subsystem {subsystem1} as it's already there" in caplog.text
    assert f"The endpoint, with address junk:5696, was not added to KMIP server " \
           f"{kmip_server_name1} on subsystem {subsystem1} as " \
           f"it's already there" in ret.error_message


def test_del_non_existing_kmip_server_endpoint(caplog, two_gateways):
    caplog.clear()
    rc = cli(["subsystem", "del_kmip_server_endpoint", "--subsystem", subsystem1,
              "--address", "junk",
              "--server-name", kmip_server_name1,
              "--port", "1234"])
    assert rc == 0
    assert f"Endpoint with address junk:1234, from " \
           f"KMIP server \"{kmip_server_name1}\" on subsystem {subsystem1} was not found. " \
           f"Nothing to do" in caplog.text
    caplog.clear()
    cli(["subsystem", "del_kmip_server_endpoint", "--subsystem", subsystem1, "--address", "junk",
         "--server-name", kmip_server_name1,
         "--port", "5696"])
    assert f"Deleting endpoint, with address junk:5696, from KMIP server " \
           f"{kmip_server_name1} on subsystem {subsystem1}: Successful" in caplog.text
    caplog.clear()
    cli(["subsystem", "list_kmip_server_endpoints"])
    assert kmip_addr in caplog.text
    assert str(kmip_port) in caplog.text
    assert "junk" not in caplog.text
    assert "5696" not in caplog.text


def test_del_kmip_server_endpoint_default_port(caplog, two_gateways):
    _, stub, _, _ = two_gateways
    caplog.clear()
    cli(["subsystem", "del_kmip_server_endpoint", "--subsystem", subsystem1,
         "--server-name", kmip_server_name1,
         "--address", "notthere"])
    assert f"KMIP server {kmip_server_name1} endpoint's port wasn't specified, will use " \
           f"default port 5696" in caplog.text

    endpoint = pb2.kmip_server_endpoint(address="notthere")
    req = pb2.del_kmip_server_endpoints_req(subsystem_nqn=subsystem1,
                                            server_name=kmip_server_name1,
                                            endpoints=[endpoint])
    caplog.clear()
    stub.del_kmip_server_endpoints(req)
    assert f"KMIP server {kmip_server_name1} endpoint's port wasn't specified, will use " \
           f"default port 5696" in caplog.text


def test_add_kmip_server_endpoint_invalid_host_name(caplog, two_gateways):
    _, stub, _, _ = two_gateways
    caplog.clear()
    rc = 0
    try:
        cli(["subsystem", "add_kmip_server_endpoint", "--subsystem", subsystem1,
             "--server-name", kmip_server_name1,
             "--address", "junk#junk"])
    except SystemExit as sysex:
        rc = sysex.code
        pass
    assert rc == 2
    assert "Invalid endpoint address junk#junk" in caplog.text
    caplog.clear()
    rc = 0
    try:
        cli(["subsystem", "add_kmip_server_endpoint", "--subsystem", subsystem1,
             "--server-name", kmip_server_name1,
             "--address", "junk-"])
    except SystemExit as sysex:
        rc = sysex.code
        pass
    assert rc == 2
    assert "Invalid endpoint address junk-" in caplog.text

    endpoint = pb2.kmip_server_endpoint(address="junk-", port=6789)
    req = pb2.add_kmip_server_endpoints_req(subsystem_nqn=subsystem1,
                                            server_name=kmip_server_name1,
                                            endpoints=[endpoint])
    caplog.clear()
    stub.add_kmip_server_endpoints(req)
    assert f'Failure adding an endpoint, with address junk-:6789, to ' \
           f'KMIP server "{kmip_server_name1}" on subsystem {subsystem1}: ' \
           f'Invalid KMIP server endpoint address "junk-"' in caplog.text


def test_add_kmip_server_endpoint_invalid_subsystem(caplog, two_gateways):
    caplog.clear()
    cli(["subsystem", "add_kmip_server_endpoint", "--subsystem", subsystem2,
         "--server-name", kmip_server_name2,
         "--address", "junk", "-p", "1234"])
    assert f"Failure adding an endpoint, with address junk:1234, to " \
           f"KMIP server \"{kmip_server_name2}\" on subsystem {subsystem2}: " \
           f"Can't find subsystem {subsystem2}" in caplog.text


def test_add_kmip_server_endpoint_no_name(caplog, two_gateways):
    _, stub, _, _ = two_gateways
    caplog.clear()
    rc = 0
    try:
        cli(["subsystem", "add_kmip_server_endpoint", "--subsystem", subsystem1,
             "--address", "junk", "-p", "1234"])
    except SystemExit as sysex:
        rc = sysex.code
        pass
    assert "error: the following arguments are required: --server-name/-s" in caplog.text
    assert rc == 2

    endpoint = pb2.kmip_server_endpoint(address="junk", port=2345)
    req = pb2.add_kmip_server_endpoints_req(subsystem_nqn=subsystem1, endpoints=[endpoint])
    caplog.clear()
    stub.add_kmip_server_endpoints(req)
    assert f'Failure adding an endpoint, with address junk:2345, to ' \
           f'KMIP server "" on subsystem {subsystem1}: ' \
           f'Invalid KMIP server name "", name can\'t be empty' in caplog.text


def test_add_kmip_server_endpoint_empty_name(caplog, two_gateways):
    _, stub, _, _ = two_gateways
    caplog.clear()
    rc = 0
    try:
        cli(["subsystem", "add_kmip_server_endpoint", "--subsystem", subsystem1,
             "--server-name", " ", "--address", "junk", "-p", "1234"])
    except SystemExit as sysex:
        rc = sysex.code
        pass
    assert "error: Server's name can't be empty" in caplog.text
    assert rc == 2

    endpoint = pb2.kmip_server_endpoint(address="junk", port=3456)
    req = pb2.add_kmip_server_endpoints_req(subsystem_nqn=subsystem1,
                                            server_name=" ", endpoints=[endpoint])
    caplog.clear()
    stub.add_kmip_server_endpoints(req)
    assert f'Failure adding an endpoint, with address junk:3456, to ' \
           f'KMIP server " " on subsystem {subsystem1}: ' \
           f'Invalid KMIP server name " ", name can\'t be empty' in caplog.text


def test_add_kmip_server_endpoint_invalid_server_name(caplog, two_gateways):
    caplog.clear()
    cli(["subsystem", "add_kmip_server_endpoint", "--subsystem", subsystem1,
         "--server-name", "..", "--address", "junk", "-p", "1234"])
    assert f'Failure adding an endpoint, with address junk:1234, to ' \
           f'KMIP server ".." on subsystem {subsystem1}: ' \
           f'Invalid KMIP server name ".."' in caplog.text
    caplog.clear()
    cli(["subsystem", "add_kmip_server_endpoint", "--subsystem", subsystem1,
         "--server-name", ".", "--address", "junk", "-p", "1234"])
    assert f'Failure adding an endpoint, with address junk:1234, to ' \
           f'KMIP server "." on subsystem {subsystem1}: ' \
           f'Invalid KMIP server name "."' in caplog.text
    caplog.clear()
    cli(["subsystem", "add_kmip_server_endpoint", "--subsystem", subsystem1,
         "--server-name", "not_valid", "--address", "junk", "-p", "1234"])
    assert f'Failure adding an endpoint, with address junk:1234, to ' \
           f'KMIP server "not_valid" on subsystem {subsystem1}: ' \
           f'Invalid KMIP server name "not_valid", contains invalid characters' in caplog.text
    caplog.clear()
    cli(["subsystem", "add_kmip_server_endpoint", "--subsystem", subsystem1,
         "--server-name", "not/valid", "--address", "junk", "-p", "1234"])
    assert f'Failure adding an endpoint, with address junk:1234, to ' \
           f'KMIP server "not/valid" on subsystem {subsystem1}: ' \
           f'Invalid KMIP server name "not/valid", contains invalid characters' in caplog.text


def test_del_kmip_server_endpoint_invalid_server_name(caplog, two_gateways):
    caplog.clear()
    cli(["subsystem", "del_kmip_server_endpoint", "--subsystem", subsystem1,
         "--server-name", "..", "--address", "junk", "-p", "1234"])
    assert f'Failure deleting endpoint, with address junk:1234, from ' \
           f'KMIP server ".." on subsystem {subsystem1}: ' \
           f'Invalid KMIP server name ".."' in caplog.text
    caplog.clear()
    cli(["subsystem", "del_kmip_server_endpoint", "--subsystem", subsystem1,
         "--server-name", ".", "--address", "junk", "-p", "1234"])
    assert f'Failure deleting endpoint, with address junk:1234, from ' \
           f'KMIP server "." on subsystem {subsystem1}: ' \
           f'Invalid KMIP server name "."' in caplog.text
    caplog.clear()
    cli(["subsystem", "del_kmip_server_endpoint", "--subsystem", subsystem1,
         "--server-name", "not_valid", "--address", "junk", "-p", "1234"])
    assert f'Failure deleting endpoint, with address junk:1234, from ' \
           f'KMIP server "not_valid" on subsystem {subsystem1}: ' \
           f'Invalid KMIP server name "not_valid", contains invalid characters' in caplog.text
    caplog.clear()
    cli(["subsystem", "del_kmip_server_endpoint", "--subsystem", subsystem1,
         "--server-name", "not/valid", "--address", "junk", "-p", "1234"])
    assert f'Failure deleting endpoint, with address junk:1234, from ' \
           f'KMIP server "not/valid" on subsystem {subsystem1}: ' \
           f'Invalid KMIP server name "not/valid", contains invalid characters' in caplog.text


def test_add_kmip_server_endpoint_missing_client_key(caplog, two_gateways):
    os.rename(f"{kmip_dir1}/client_key.pem", f"{kmip_dir1}/client_key.XXX")
    caplog.clear()
    try:
        cli(["subsystem", "add_kmip_server_endpoint", "--subsystem", subsystem1,
             "--server-name", kmip_server_name1,
             "--address", "junk", "-p", "1234"])
    finally:
        os.rename(f"{kmip_dir1}/client_key.XXX", f"{kmip_dir1}/client_key.pem")
    assert f"Failure adding an endpoint, with address junk:1234, to " \
           f"KMIP server \"{kmip_server_name1}\" on subsystem {subsystem1}: " \
           f"Missing client key {kmip_dir_prefix}{kmip_server_name1}/certs/" \
           f"client_key.pem" in caplog.text


def test_add_kmip_server_endpoint_missing_client_certificate(caplog, two_gateways):
    os.rename(f"{kmip_dir1}/client_cert.pem", f"{kmip_dir1}/client_cert.XXX")
    caplog.clear()
    try:
        cli(["subsystem", "add_kmip_server_endpoint", "--subsystem", subsystem1,
             "--server-name", kmip_server_name1,
             "--address", "junk", "-p", "5678"])
    finally:
        os.rename(f"{kmip_dir1}/client_cert.XXX", f"{kmip_dir1}/client_cert.pem")
    assert f"Failure adding an endpoint, with address junk:5678, to " \
           f"KMIP server \"{kmip_server_name1}\" on subsystem {subsystem1}: " \
           f"Missing client certificate {kmip_dir_prefix}{kmip_server_name1}/certs/" \
           f"client_cert.pem" in caplog.text


def test_add_kmip_server_endpoint_missing_ca_certificate(caplog, two_gateways):
    os.rename(f"{kmip_dir1}/ca_cert.pem", f"{kmip_dir1}/ca_cert.XXX")
    caplog.clear()
    try:
        cli(["subsystem", "add_kmip_server_endpoint", "--subsystem", subsystem1,
             "--server-name", kmip_server_name1,
             "--address", "junk", "-p", "9012"])
    finally:
        os.rename(f"{kmip_dir1}/ca_cert.XXX", f"{kmip_dir1}/ca_cert.pem")
    assert f"Failure adding an endpoint, with address junk:9012, to " \
           f"KMIP server \"{kmip_server_name1}\" on subsystem {subsystem1}: " \
           f"Missing CA certificate {kmip_dir_prefix}{kmip_server_name1}/certs/" \
           f"ca_cert.pem" in caplog.text


def test_add_kmip_server_endpoint_with_same_attributes_different_subsys(caplog, two_gateways):
    caplog.clear()
    cli(["subsystem", "add", "--subsystem", subsystem2, "--no-group-append"])
    assert f"Adding subsystem {subsystem2}: Successful" in caplog.text
    caplog.clear()
    cli(["subsystem", "add_kmip_server_endpoint", "--subsystem", subsystem2,
         "--address", kmip_addr,
         "--server-name", kmip_server_name1,
         "--port", str(kmip_port)])
    assert f"Adding an endpoint, with address {kmip_addr}:{kmip_port}, to KMIP server " \
           f"{kmip_server_name1} on subsystem {subsystem2}: Successful" in caplog.text


def test_add_kmip_server_endpoint_with_different_server_name(caplog, two_gateways):
    caplog.clear()
    cli(["subsystem", "add_kmip_server_endpoint", "--subsystem", subsystem2,
         "--address", "junkjunk",
         "--server-name", kmip_server_name2,
         "--port", "9876"])
    assert f"Failure adding an endpoint, with address junkjunk:9876, to KMIP server " \
           f"\"{kmip_server_name2}\" on subsystem {subsystem2}: Subsystem already uses KMIP " \
           f"server \"{kmip_server_name1}\", no other server is allowed" in caplog.text


def test_list_kmip_server_endpoints_two_subsystems(caplog, two_gateways):
    caplog.clear()
    endpoints = cli_test(["subsystem", "list_kmip_server_endpoints"])
    assert endpoints.status == 0
    assert len(endpoints.endpoints) == 2
    actual = {
        (ep.subsystem_nqn, ep.server_name, ep.address, ep.port)
        for ep in endpoints.endpoints
    }
    expected = {
        (subsystem1, kmip_server_name1, kmip_addr, kmip_port),
        (subsystem2, kmip_server_name1, kmip_addr, kmip_port),
    }
    assert actual == expected
    caplog.clear()
    endpoints = cli_test(["subsystem", "list_kmip_server_endpoints", "--subsystem", subsystem2])
    assert endpoints.status == 0
    assert len(endpoints.endpoints) == 1
    assert endpoints.endpoints[0].subsystem_nqn == subsystem2
    assert endpoints.endpoints[0].server_name == kmip_server_name1
    assert endpoints.endpoints[0].address == kmip_addr
    assert endpoints.endpoints[0].port == kmip_port
    caplog.clear()
    cli(["subsystem", "del", "--subsystem", subsystem2])
    assert f"Deleting subsystem {subsystem2}: Successful" in caplog.text


def test_wrong_encryption_format(caplog, two_gateways):
    _, stub, _, _ = two_gateways
    key_id = add_key_to_kmip_server_endpoint(kmip_dir1, kmip_addr, kmip_port, "bla")
    caplog.clear()
    rc = 0
    try:
        cli(["namespace", "add", "--subsystem", subsystem1, "--rbd-pool", pool,
             "--rbd-image", image, "--size", "16MB",
             "--rbd-create-image", "--encryption-format", "JUNK", "--key-id", key_id])
    except SystemExit as sysex:
        rc = sysex.code
        pass
    assert "error: argument --encryption-format/-f: invalid choice: 'junk' " \
           "(choose from " in caplog.text
    assert rc == 2

    enc_entries = [pb2.encryption_entry(format=5, key_id=key_id)]
    ns_add_req = pb2.namespace_add_req(rbd_pool_name=pool,
                                       rbd_image_name=image,
                                       subsystem_nqn=subsystem1,
                                       block_size=512,
                                       create_image=True,
                                       size=16777216,
                                       encryption_entries=enc_entries)
    caplog.clear()
    ret = stub.namespace_add(ns_add_req)
    assert ret.status != 0
    assert f"Failure adding namespace to {subsystem1}: Invalid encryption format 5" in caplog.text


def test_encryption_algorithm_with_no_format(caplog, two_gateways):
    _, stub, _, _ = two_gateways
    key_id = add_key_to_kmip_server_endpoint(kmip_dir1, kmip_addr, kmip_port, "bla")
    caplog.clear()
    rc = 0
    try:
        cli(["namespace", "add", "--subsystem", subsystem1, "--rbd-pool", pool,
             "--rbd-image", image, "--size", "16MB",
             "--rbd-create-image", "--encryption-algorithm", "AES256", "--key-id", key_id])
    except SystemExit as sysex:
        rc = sysex.code
        pass
    assert rc == 2
    assert "error: Encryption algorithm is only allowed when an encryption format " \
           "is specified" in caplog.text

    ns_add_req = pb2.namespace_add_req(rbd_pool_name=pool,
                                       rbd_image_name=image,
                                       subsystem_nqn=subsystem1,
                                       block_size=512,
                                       create_image=True,
                                       size=16777216,
                                       encryption_entries=[],
                                       encryption_algorithm="aes256")
    caplog.clear()
    ret = stub.namespace_add(ns_add_req)
    assert ret.status != 0
    assert f"Failure adding namespace to {subsystem1}: Can\'t have an encryption algorithm " \
           f"without an encryption format" in caplog.text


def test_key_id_with_no_format(caplog, two_gateways):
    _, stub, _, _ = two_gateways
    key_id = add_key_to_kmip_server_endpoint(kmip_dir1, kmip_addr, kmip_port, "bla")
    caplog.clear()
    rc = 0
    try:
        cli(["namespace", "add", "--subsystem", subsystem1, "--rbd-pool", pool,
             "--rbd-image", image, "--size", "16MB",
             "--rbd-create-image", "--key-id", key_id])
    except SystemExit as sysex:
        rc = sysex.code
        pass
    assert rc == 2
    assert "error: Key IDs are only valid when an encryption format " \
           "is specified" in caplog.text

    enc_entries = [pb2.encryption_entry(key_id=key_id)]
    ns_add_req = pb2.namespace_add_req(rbd_pool_name=pool,
                                       rbd_image_name=image,
                                       subsystem_nqn=subsystem1,
                                       block_size=512,
                                       create_image=True,
                                       size=16777216,
                                       encryption_entries=enc_entries)
    caplog.clear()
    ret = stub.namespace_add(ns_add_req)
    assert ret.status != 0
    assert f"Failure adding namespace to {subsystem1}: Mustn\'t have a key ID when encryption " \
           f"format is not set" in caplog.text


def test_encryption_no_key_id(caplog, two_gateways):
    _, stub, _, _ = two_gateways
    caplog.clear()
    rc = 0
    try:
        cli(["namespace", "add", "--subsystem", subsystem1, "--rbd-pool", pool,
             "--rbd-image", image, "--size", "16MB",
             "--rbd-create-image", "--encryption-format", "luks2"])
    except SystemExit as sysex:
        rc = sysex.code
        pass
    assert "error: Must have a key ID when using encryption" in caplog.text
    assert rc == 2

    enc_entries = [pb2.encryption_entry(format="luks1")]
    ns_add_req = pb2.namespace_add_req(rbd_pool_name=pool,
                                       rbd_image_name=image,
                                       subsystem_nqn=subsystem1,
                                       block_size=512,
                                       create_image=True,
                                       size=16777216,
                                       encryption_entries=enc_entries)
    caplog.clear()
    ret = stub.namespace_add(ns_add_req)
    assert ret.status != 0
    assert f"Failure adding namespace to {subsystem1}: Must have a key ID when encryption " \
           f"format is set" in caplog.text


def test_number_of_formats_and_key_ids_mismatch(caplog, two_gateways):
    _, stub, _, _ = two_gateways
    key_id = add_key_to_kmip_server_endpoint(kmip_dir1, kmip_addr, kmip_port, "bla")
    key_id2 = add_key_to_kmip_server_endpoint(kmip_dir1, kmip_addr, kmip_port, "junk")
    caplog.clear()
    rc = 0
    try:
        cli(["namespace", "add", "--subsystem", subsystem1, "--rbd-pool", pool,
             "--rbd-image", image, "--encryption-format", "luks2", "luks1", "--key-id", key_id])
    except SystemExit as sysex:
        rc = sysex.code
        pass
    assert "error: The number of key IDs should match the number of encryption " \
           "formats" in caplog.text
    assert rc == 2
    caplog.clear()
    rc = 0
    try:
        cli(["namespace", "add", "--subsystem", subsystem1, "--rbd-pool", pool,
             "--rbd-image", image,
             "--encryption-format", "luks2", "--key-id", key_id, key_id2])
    except SystemExit as sysex:
        rc = sysex.code
        pass
    assert "error: The number of key IDs should match the number of encryption " \
           "formats" in caplog.text
    assert rc == 2

    enc_entries = [pb2.encryption_entry(format="luks1", key_id=key_id),
                   pb2.encryption_entry(format="luks2")]
    ns_add_req = pb2.namespace_add_req(rbd_pool_name=pool,
                                       rbd_image_name=image,
                                       subsystem_nqn=subsystem1,
                                       block_size=512,
                                       encryption_entries=enc_entries)
    caplog.clear()
    ret = stub.namespace_add(ns_add_req)
    assert ret.status != 0
    assert f"Failure adding namespace to {subsystem1}: Must have a key ID when encryption " \
           f"format is set" in caplog.text

    enc_entries = [pb2.encryption_entry(format="luks1", key_id=key_id),
                   pb2.encryption_entry(key_id=key_id2)]
    ns_add_req = pb2.namespace_add_req(rbd_pool_name=pool,
                                       rbd_image_name=image,
                                       subsystem_nqn=subsystem1,
                                       block_size=512,
                                       encryption_entries=enc_entries)
    caplog.clear()
    ret = stub.namespace_add(ns_add_req)
    assert ret.status != 0
    assert f"Failure adding namespace to {subsystem1}: Mustn\'t have a key ID when encryption " \
           f"format is not set" in caplog.text


def test_multiple_formats_with_create(caplog, two_gateways):
    _, stub, _, _ = two_gateways
    key_id = add_key_to_kmip_server_endpoint(kmip_dir1, kmip_addr, kmip_port, "bla")
    key_id2 = add_key_to_kmip_server_endpoint(kmip_dir1, kmip_addr, kmip_port, "junk")
    caplog.clear()
    rc = 0
    try:
        cli(["namespace", "add", "--subsystem", subsystem1, "--rbd-pool", pool,
             "--rbd-image", image, "--size", "16MB",
             "--rbd-create-image", "--encryption-format", "luks2", "luks1",
             "--key-id", key_id, key_id2])
    except SystemExit as sysex:
        rc = sysex.code
        pass
    assert "error: at most one encryption format can be specified when creating a " \
           "new image" in caplog.text
    assert rc == 2

    enc_entries = [pb2.encryption_entry(format="luks1", key_id=key_id),
                   pb2.encryption_entry(format="luks2", key_id=key_id2)]
    ns_add_req = pb2.namespace_add_req(rbd_pool_name=pool,
                                       rbd_image_name=image,
                                       subsystem_nqn=subsystem1,
                                       block_size=512,
                                       create_image=True,
                                       size=16777216,
                                       encryption_entries=enc_entries)
    caplog.clear()
    ret = stub.namespace_add(ns_add_req)
    assert ret.status != 0
    assert f"Failure adding namespace to {subsystem1}: At most one encryption format can be " \
           f"specified when creating a new image" in caplog.text


def test_create_with_encryption(caplog, two_gateways):
    key_id = add_key_to_kmip_server_endpoint(kmip_dir1, kmip_addr, kmip_port, "bla")
    caplog.clear()
    cli(["namespace", "add", "--subsystem", subsystem1, "--rbd-pool", pool,
         "--rbd-image", image, "--size", "16MB",
         "--rbd-create-image", "--encryption-format", "luks1",
         "--key-id", key_id])
    wait_for_string(caplog, f"Adding namespace 1 to {subsystem1}: Successful", 5)
    wait_for_string(caplog, f'encryption_entries: [(format: luks1, key id: {key_id})], '
                            f'encryption_algorithm: no_algorithm, context: <', 5)
    wait_for_string(caplog, f'encryption_entries: [(format: luks1, key id: {key_id})], '
                            f'encryption_algorithm: no_algorithm, context: None', 60)


def test_delete_the_last_server_endpoint(caplog, two_gateways):
    endpoints = cli_test(["subsystem", "list_kmip_server_endpoints", "--subsystem", subsystem1])
    assert endpoints.status == 0
    assert len(endpoints.endpoints) == 1
    caplog.clear()
    cli(["subsystem", "del_kmip_server_endpoint", "--subsystem", subsystem1,
         "--address", kmip_addr,
         "--server-name", kmip_server_name1,
         "--port", str(kmip_port)])
    assert f"Failure deleting endpoints from KMIP server \"{kmip_server_name1}\" on subsystem " \
           f"{subsystem1}: There are encrypted (or degraded) " \
           f"namespaces in the subsystem. Either delete these namespaces or use the \"force\" " \
           f"parameter." in caplog.text
    endpoints = cli_test(["subsystem", "list_kmip_server_endpoints", "--subsystem", subsystem1])
    assert endpoints.status == 0
    assert len(endpoints.endpoints) == 1
    caplog.clear()
    cli(["subsystem", "del_kmip_server_endpoint", "--subsystem", subsystem1,
         "--address", kmip_addr,
         "--server-name", kmip_server_name1,
         "--port", str(kmip_port), "--force"])
    assert f"Deleting endpoints of server \"{kmip_server_name1}\" on {subsystem1} " \
           f"while there are still encrypted (or degraded) namespaces in the subsystem. " \
           f"Will continue as the \"force\" parameter was used." in caplog.text
    endpoints = cli_test(["subsystem", "list_kmip_server_endpoints", "--subsystem", subsystem1])
    assert endpoints.status == 0
    assert len(endpoints.endpoints) == 0
    caplog.clear()
    cli(["subsystem", "add_kmip_server_endpoint", "--subsystem", subsystem1,
         "--address", kmip_addr, "--server-name", kmip_server_name1,
         "--port", str(kmip_port)])
    assert f"Adding an endpoint, with address {kmip_addr}:{kmip_port}, to KMIP server " \
           f"{kmip_server_name1} on subsystem {subsystem1}: Successful" in caplog.text
    endpoints = cli_test(["subsystem", "list_kmip_server_endpoints", "--subsystem", subsystem1])
    assert endpoints.status == 0
    assert len(endpoints.endpoints) == 1
    caplog.clear()
    cli(["namespace", "del", "--subsystem", subsystem1, "--nsid", "1"])
    assert f"Deleting namespace 1 from {subsystem1}: Successful" in caplog.text
    time.sleep(20)
    caplog.clear()
    cli(["subsystem", "del_kmip_server_endpoint", "--subsystem", subsystem1,
         "--address", kmip_addr, "--server-name", kmip_server_name1,
         "--port", str(kmip_port)])
    assert f"Deleting endpoint, with address {kmip_addr}:{kmip_port}, from KMIP server " \
           f"{kmip_server_name1} on subsystem {subsystem1}: Successful" in caplog.text
    assert '"force"' not in caplog.text
    endpoints = cli_test(["subsystem", "list_kmip_server_endpoints", "--subsystem", subsystem1])
    assert endpoints.status == 0
    assert len(endpoints.endpoints) == 0
    caplog.clear()
    cli(["subsystem", "add_kmip_server_endpoint", "--subsystem", subsystem1,
         "--address", kmip_addr, "--server-name", kmip_server_name1,
         "--port", str(kmip_port)])
    assert f"Adding an endpoint, with address {kmip_addr}:{kmip_port}, to KMIP server " \
           f"{kmip_server_name1} on subsystem {subsystem1}: Successful" in caplog.text
    endpoints = cli_test(["subsystem", "list_kmip_server_endpoints", "--subsystem", subsystem1])
    assert endpoints.status == 0
    assert len(endpoints.endpoints) == 1


def test_encryption_algorithm_without_create(caplog, two_gateways):
    _, stub, _, _ = two_gateways
    key_id = add_key_to_kmip_server_endpoint(kmip_dir1, kmip_addr, kmip_port, "bla")
    caplog.clear()
    rc = 0
    try:
        cli(["namespace", "add", "--subsystem", subsystem1, "--rbd-pool", pool,
             "--rbd-image", image,
             "--encryption-format", "luks1", "--key-id", key_id,
             "--encryption-algorithm", "aes128"])
    except SystemExit as sysex:
        rc = sysex.code
        pass
    assert "error: --encryption-algorithm argument is not allowed for add command when RBD " \
           "image creation is disabled" in caplog.text
    assert rc == 2

    enc_entries = [pb2.encryption_entry(format="luks1", key_id=key_id)]
    ns_add_req = pb2.namespace_add_req(rbd_pool_name=pool,
                                       rbd_image_name=image,
                                       subsystem_nqn=subsystem1,
                                       block_size=512,
                                       encryption_entries=enc_entries,
                                       encryption_algorithm="aes128")
    caplog.clear()
    ret = stub.namespace_add(ns_add_req)
    assert ret.status != 0
    assert f'encryption_entries: [(format: luks1, key id: {key_id})], encryption_algorithm: ' \
           f'aes128, context: <' in caplog.text
    assert f"Failure adding namespace to {subsystem1}: Encryption algorithm is only allowed " \
           f"when creating a new image" in caplog.text


def test_encryption_algorithm_update(caplog, two_gateways):
    gwA, _, gwB, _ = two_gateways
    key_id = add_key_to_kmip_server_endpoint(kmip_dir1, kmip_addr, kmip_port, "bla")
    configA = gwA.gateway_rpc.config
    configB = gwB.gateway_rpc.config
    portA = configA.config["gateway"]["port"]
    portB = configB.config["gateway"]["port"]
    caplog.clear()
    cli(["namespace", "add", "--subsystem", subsystem1, "--rbd-pool", pool,
         "--rbd-image", image5,
         "--rbd-create-image", "--size", "16MB",
         "--encryption-format", "luks1", "--key-id", key_id,
         "--encryption-algorithm", "aes128"])
    wait_for_string(caplog, f"Adding namespace 1 to {subsystem1}: Successful", 5)
    wait_for_string(caplog, f'encryption_entries: [(format: luks1, key id: {key_id})], '
                            f'encryption_algorithm: aes128, context: <', 5)
    wait_for_string(caplog, f'encryption_entries: [(format: luks1, key id: {key_id})], '
                            f'encryption_algorithm: aes128, context: None', 60)
    caplog.clear()
    cli(["--format", "json", "--server-port", portA, "namespace", "list",
         "--subsystem", subsystem1, "--nsid", "1"])
    assert '"nsid": 1' in caplog.text
    assert '"format": "luks1"' in caplog.text
    assert f'"key_id": "{key_id}"' in caplog.text
    assert '"encryption_algorithm"' not in caplog.text
    caplog.clear()
    cli(["--format", "json", "--server-port", portB, "namespace", "list",
         "--subsystem", subsystem1, "--nsid", "1"])
    assert '"nsid": 1' in caplog.text
    assert '"format": "luks1"' in caplog.text
    assert f'"key_id": "{key_id}"' in caplog.text
    cli(["namespace", "del", "--subsystem", subsystem1, "--nsid", "1"])
    assert f"Deleting namespace 1 from {subsystem1}: Successful" in caplog.text


def test_open_with_encryption(caplog, two_gateways):
    key_id = add_key_to_kmip_server_endpoint(kmip_dir1, kmip_addr, kmip_port, "bla")
    caplog.clear()
    cli(["namespace", "add", "--subsystem", subsystem1, "--rbd-pool", pool,
         "--rbd-image", image, "--encryption-format", "luks1", "--key-id", key_id])
    wait_for_string(caplog, f"Adding namespace 1 to {subsystem1}: Successful", 5)
    wait_for_string(caplog, f'encryption_entries: [(format: luks1, key id: {key_id})], '
                            f'encryption_algorithm: no_algorithm, context: <', 5)
    wait_for_string(caplog, f'encryption_entries: [(format: luks1, key id: {key_id})], '
                            f'encryption_algorithm: no_algorithm, context: None', 60)
    caplog.clear()
    cli(["namespace", "del", "--subsystem", subsystem1, "--nsid", "1"])
    assert f"Deleting namespace 1 from {subsystem1}: Successful" in caplog.text
    time.sleep(20)


def test_open_with_encryption_wrong_key_id(caplog, two_gateways):
    key_id = add_key_to_kmip_server_endpoint(kmip_dir1, kmip_addr, kmip_port, "wrong")
    caplog.clear()
    cli(["namespace", "add", "--subsystem", subsystem1, "--rbd-pool", pool,
         "--rbd-image", image, "--encryption-format", "luks1", "--key-id", key_id])
    assert f"Failure adding namespace to {subsystem1}: Wrong passphrase for RBD " \
           f"image {pool}/{image}" in caplog.text


def test_open_with_encryption_wrong_format(caplog, two_gateways):
    key_id = add_key_to_kmip_server_endpoint(kmip_dir1, kmip_addr, kmip_port, "bla")
    caplog.clear()
    cli(["namespace", "add", "--subsystem", subsystem1, "--rbd-pool", pool,
         "--rbd-image", image, "--encryption-format", "luks2", "--key-id", key_id])
    assert f"Failure adding namespace to {subsystem1}: RBD " \
           f"image {pool}/{image} is not formatted for encryption or " \
           f"is formatted using the wrong encryption format" in caplog.text


def test_open_with_encryption_plain_image(caplog, two_gateways):
    key_id = add_key_to_kmip_server_endpoint(kmip_dir1, kmip_addr, kmip_port, "bla")
    caplog.clear()
    cli(["namespace", "add", "--subsystem", subsystem1, "--rbd-pool", pool,
         "--rbd-image", image6, "--rbd-create-image", "--size", "16MB"])
    wait_for_string(caplog, f"Adding namespace 1 to {subsystem1}: Successful", 5)
    caplog.clear()
    cli(["namespace", "del", "--subsystem", subsystem1, "--nsid", "1"])
    assert f"Deleting namespace 1 from {subsystem1}: Successful" in caplog.text
    caplog.clear()
    cli(["namespace", "add", "--subsystem", subsystem1, "--rbd-pool", pool,
         "--rbd-image", image6, "--encryption-format", "luks1", "--key-id", key_id])
    assert f"Failure adding namespace to {subsystem1}: RBD " \
           f"image {pool}/{image6} is not formatted for encryption or " \
           f"is formatted using the wrong encryption format" in caplog.text


def test_open_cloned_image_triple(caplog, two_gateways):
    key_id = add_key_to_kmip_server_endpoint(kmip_dir1, kmip_addr, kmip_port, "bla")
    key_id2 = add_key_to_kmip_server_endpoint(kmip_dir1, kmip_addr, kmip_port, "junk")
    key_id3 = add_key_to_kmip_server_endpoint(kmip_dir1, kmip_addr, kmip_port, "stam")
    caplog.clear()
    cli(["namespace", "add", "--subsystem", subsystem1, "--rbd-pool", pool,
         "--rbd-image", cloned_image2, "--encryption-format", "luks1", "luks1", "luks2",
         "--key-id", key_id3, key_id2, key_id])
    assert f"Failure adding namespace to {subsystem1}: " \
           f"RBD image {pool}/{cloned_image2} is not formatted for encryption or " \
           f"is formatted using the wrong encryption format" in caplog.text
    caplog.clear()
    cli(["namespace", "add", "--subsystem", subsystem1, "--rbd-pool", pool,
         "--rbd-image", cloned_image2, "--encryption-format", "luks2", "luks1", "luks1",
         "--key-id", key_id3, key_id2, key_id])
    wait_for_string(caplog, f"Adding namespace 1 to {subsystem1}: Successful", 5)
    wait_for_string(caplog, f'encryption_entries: [(format: luks2, key id: {key_id3}), '
                            f'(format: luks1, key id: {key_id2}), '
                            f'(format: luks1, key id: {key_id})], '
                            f'encryption_algorithm: no_algorithm, context: <', 5)
    wait_for_string(caplog, f'encryption_entries: [(format: luks2, key id: {key_id3}), '
                            f'(format: luks1, key id: {key_id2}), '
                            f'(format: luks1, key id: {key_id})], '
                            f'encryption_algorithm: no_algorithm, context: None', 60)
    caplog.clear()
    cli(["--format", "json", "namespace", "list", "--subsystem", subsystem1, "--nsid", "1"])
    assert f'"encryption_entries":[{{"format":"luks2","key_id":"{key_id3}"}},' \
           f'{{"format":"luks1","key_id":"{key_id2}"}},' \
           f'{{"format":"luks1","key_id":"{key_id}"}}]' \
           in caplog.text.replace(" ", "").replace("\n", "")
    assert '"encryption_algorithm"' not in caplog.text
    caplog.clear()
    cli(["namespace", "del", "--subsystem", subsystem1, "--nsid", "1"])
    assert f"Deleting namespace 1 from {subsystem1}: Successful" in caplog.text
    time.sleep(20)


def test_open_cloned_image_double(caplog, two_gateways):
    key_id = add_key_to_kmip_server_endpoint(kmip_dir1, kmip_addr, kmip_port, "bla")
    key_id2 = add_key_to_kmip_server_endpoint(kmip_dir1, kmip_addr, kmip_port, "junk")
    caplog.clear()
    cli(["namespace", "add", "--subsystem", subsystem1, "--rbd-pool", pool,
         "--rbd-image", cloned_image, "--encryption-format", "luks1", "luks1",
         "--key-id", key_id2, key_id])
    wait_for_string(caplog, f"Adding namespace 1 to {subsystem1}: Successful", 5)
    wait_for_string(caplog, f'encryption_entries: [(format: luks1, key id: {key_id2}), '
                            f'(format: luks1, key id: {key_id})], '
                            f'encryption_algorithm: no_algorithm, context: <', 5)
    wait_for_string(caplog, f'encryption_entries: [(format: luks1, key id: {key_id2}), '
                            f'(format: luks1, key id: {key_id})], '
                            f'encryption_algorithm: no_algorithm, context: None', 60)
    caplog.clear()
    cli(["--format", "json", "namespace", "list", "--subsystem", subsystem1, "--nsid", "1"])
    assert f'"encryption_entries":[{{"format":"luks1","key_id":"{key_id2}"}},' \
           f'{{"format":"luks1","key_id":"{key_id}"}}]' \
           in caplog.text.replace(" ", "").replace("\n", "")
    assert '"encryption_algorithm"' not in caplog.text
    caplog.clear()
    cli(["namespace", "del", "--subsystem", subsystem1, "--nsid", "1"])
    assert f"Deleting namespace 1 from {subsystem1}: Successful" in caplog.text
    time.sleep(20)


def test_open_cloned_image_parent(caplog, two_gateways):
    key_id = add_key_to_kmip_server_endpoint(kmip_dir1, kmip_addr, kmip_port, "bla")
    caplog.clear()
    cli(["namespace", "add", "--subsystem", subsystem1, "--rbd-pool", pool,
         "--rbd-image", stacked_image, "--encryption-format", "luks1",
         "--key-id", key_id])
    wait_for_string(caplog, f"Adding namespace 1 to {subsystem1}: Successful", 5)
    wait_for_string(caplog, f'encryption_entries: [(format: luks1, key id: {key_id})], '
                            f'encryption_algorithm: no_algorithm, context: <', 5)
    wait_for_string(caplog, f'encryption_entries: [(format: luks1, key id: {key_id})], '
                            f'encryption_algorithm: no_algorithm, context: None', 60)
    caplog.clear()
    cli(["--format", "json", "namespace", "list", "--subsystem", subsystem1, "--nsid", "1"])
    assert f'"encryption_entries":[{{"format":"luks1","key_id":"{key_id}"}}]' \
           in caplog.text.replace(" ", "").replace("\n", "")
    assert '"encryption_algorithm"' not in caplog.text
    caplog.clear()
    cli(["namespace", "del", "--subsystem", subsystem1, "--nsid", "1"])
    assert f"Deleting namespace 1 from {subsystem1}: Successful" in caplog.text
    time.sleep(20)


def test_list_namespaces(caplog, two_gateways):
    gwA, _, gwB, _ = two_gateways
    key_id = add_key_to_kmip_server_endpoint(kmip_dir1, kmip_addr, kmip_port, "bla")
    configA = gwA.gateway_rpc.config
    configB = gwB.gateway_rpc.config
    portA = configA.config["gateway"]["port"]
    portB = configB.config["gateway"]["port"]
    caplog.clear()
    cli(["namespace", "add", "--subsystem", subsystem1, "--rbd-pool", pool,
         "--rbd-image", image, "--encryption-format", "luks1", "--key-id", key_id])
    wait_for_string(caplog, f"Adding namespace 1 to {subsystem1}: Successful", 5)
    wait_for_string(caplog, f'encryption_entries: [(format: luks1, key id: {key_id})], '
                            f'encryption_algorithm: no_algorithm, context: <', 5)
    wait_for_string(caplog, f'encryption_entries: [(format: luks1, key id: {key_id})], '
                            f'encryption_algorithm: no_algorithm, context: None', 60)
    caplog.clear()
    cli(["--format", "json", "--server-port", portA, "namespace", "list",
         "--subsystem", subsystem1, "--nsid", "1"])
    assert '"nsid": 1' in caplog.text
    assert '"format": "luks1"' in caplog.text
    assert f'"key_id": "{key_id}"' in caplog.text
    assert '"encryption_algorithm"' not in caplog.text
    caplog.clear()
    cli(["--format", "json", "--server-port", portB, "namespace", "list",
         "--subsystem", subsystem1, "--nsid", "1"])
    assert '"nsid": 1' in caplog.text
    assert '"format": "luks1"' in caplog.text
    assert f'"key_id": "{key_id}"' in caplog.text
    caplog.clear()
    cli(["namespace", "del", "--subsystem", subsystem1, "--nsid", "1"])
    assert f"Deleting namespace 1 from {subsystem1}: Successful" in caplog.text
    time.sleep(20)


def test_open_with_encryption_second_endpoint(caplog, two_gateways):
    caplog.clear()
    cli(["subsystem", "add_kmip_server_endpoint", "--subsystem", subsystem1,
         "--address", kmip_addr,
         "--server-name", kmip_server_name1,
         "--port", str(kmip_port2)])
    assert f"Adding an endpoint, with address {kmip_addr}:{kmip_port2}, to KMIP server " \
           f"{kmip_server_name1} on subsystem {subsystem1}: Successful" in caplog.text
    time.sleep(10)
    key_id = add_key_to_kmip_server_endpoint(kmip_dir1, kmip_addr, kmip_port, "bla")
    key_id2 = add_key_to_kmip_server_endpoint(kmip_dir1, kmip_addr, kmip_port2, "bla")
    assert key_id != key_id2
    caplog.clear()
    cli(["subsystem", "del_kmip_server_endpoint", "--subsystem", subsystem1,
         "--address", kmip_addr,
         "--server-name", kmip_server_name1,
         "--port", str(kmip_port)])
    assert f"Deleting endpoint, with address {kmip_addr}:{kmip_port}, from KMIP server " \
           f"{kmip_server_name1} on subsystem {subsystem1}: Successful" in caplog.text
    clear_kmip_server_endpoint_keys_cache(kmip_dir1, kmip_addr, kmip_port)
    time.sleep(20)
    caplog.clear()
    cli(["namespace", "add", "--subsystem", subsystem1, "--rbd-pool", pool,
         "--rbd-image", image, "--encryption-format", "luks1", "--key-id", key_id])
    assert f"Failed to get key {key_id} from {kmip_addr}:{kmip_port2}" in caplog.text
    assert f"Failure adding namespace to {subsystem1}: Can't fetch passphrase for id " \
           f"{key_id}" in caplog.text
    caplog.clear()
    cli(["namespace", "add", "--subsystem", subsystem1, "--rbd-pool", pool,
         "--rbd-image", image, "--encryption-format", "luks1", "--key-id", key_id2])
    wait_for_string(caplog, f"Adding namespace 1 to {subsystem1}: Successful", 5)
    wait_for_string(caplog, f'encryption_entries: [(format: luks1, key id: {key_id2})], '
                            f'encryption_algorithm: no_algorithm, context: <', 5)
    wait_for_string(caplog, f'encryption_entries: [(format: luks1, key id: {key_id2})], '
                            f'encryption_algorithm: no_algorithm, context: None', 60)
    caplog.clear()
    cli(["namespace", "del", "--subsystem", subsystem1, "--nsid", "1"])
    assert f"Deleting namespace 1 from {subsystem1}: Successful" in caplog.text


def test_open_with_encryption_second_server(caplog, two_gateways):
    caplog.clear()
    cli(["subsystem", "add", "--subsystem", subsystem2, "--no-group-append"])
    assert f"Adding subsystem {subsystem2}: Successful" in caplog.text
    caplog.clear()
    cli(["subsystem", "add_kmip_server_endpoint", "--subsystem", subsystem2,
         "--address", kmip_addr,
         "--server-name", kmip_server_name2,
         "--port", str(kmip_port3)])
    assert f"Adding an endpoint, with address {kmip_addr}:{kmip_port3}, to KMIP server " \
           f"{kmip_server_name2} on subsystem {subsystem2}: Successful" in caplog.text
    time.sleep(10)
    caplog.clear()
    cli(["subsystem", "list_kmip_server_endpoints", "--server-name", kmip_server_name2])
    assert kmip_addr in caplog.text
    assert str(kmip_port3) in caplog.text
    assert str(kmip_port) not in caplog.text
    assert str(kmip_port2) not in caplog.text
    assert kmip_server_name2 in caplog.text
    assert kmip_server_name1 not in caplog.text
    key_id = add_key_to_kmip_server_endpoint(kmip_dir1, kmip_addr, kmip_port2, "bla")
    add_key_to_kmip_server_endpoint(kmip_dir2, kmip_addr, kmip_port3, "dummy1")
    add_key_to_kmip_server_endpoint(kmip_dir2, kmip_addr, kmip_port3, "dummy2")
    key_id2 = add_key_to_kmip_server_endpoint(kmip_dir2, kmip_addr, kmip_port3, "bla")
    assert key_id != key_id2
    caplog.clear()
    cli(["subsystem", "del_kmip_server_endpoint", "--subsystem", subsystem1, "--address", kmip_addr,
         "--server-name", kmip_server_name1,
         "--port", str(kmip_port2)])
    assert f"Deleting endpoint, with address {kmip_addr}:{kmip_port2}, from KMIP server " \
           f"{kmip_server_name1} on subsystem {subsystem1}: Successful" in caplog.text
    clear_kmip_server_endpoint_keys_cache(kmip_dir1, kmip_addr, kmip_port2)
    time.sleep(20)
    caplog.clear()
    cli(["namespace", "add", "--subsystem", subsystem2, "--rbd-pool", pool,
         "--rbd-image", image, "--encryption-format", "luks1", "--key-id", key_id])
    assert f"Failure adding namespace to {subsystem2}: Wrong passphrase for RBD " \
           f"image {pool}/{image}" in caplog.text
    caplog.clear()
    cli(["namespace", "add", "--subsystem", subsystem2, "--rbd-pool", pool,
         "--rbd-image", image, "--encryption-format", "luks1", "--key-id", key_id2])
    wait_for_string(caplog, f"Adding namespace 1 to {subsystem2}: Successful", 5)
    wait_for_string(caplog, f'encryption_entries: [(format: luks1, key id: {key_id2})], '
                            f'encryption_algorithm: no_algorithm, context: <', 5)
    wait_for_string(caplog, f'encryption_entries: [(format: luks1, key id: {key_id2})], '
                            f'encryption_algorithm: no_algorithm, context: None', 60)
    caplog.clear()
    cli(["namespace", "del", "--subsystem", subsystem2, "--nsid", "1"])
    assert f"Deleting namespace 1 from {subsystem2}: Successful" in caplog.text
    time.sleep(20)


def test_delete_last_server_endpoint_no_encrypted_namespaces(caplog, two_gateways):
    caplog.clear()
    cli(["subsystem", "add", "--subsystem", subsystem4, "--no-group-append"])
    assert f"Adding subsystem {subsystem4}: Successful" in caplog.text
    caplog.clear()
    cli(["subsystem", "add_kmip_server_endpoint", "--subsystem", subsystem4,
         "--address", kmip_addr,
         "--server-name", kmip_server_name1,
         "--port", str(kmip_port4)])
    assert f"Adding an endpoint, with address {kmip_addr}:{kmip_port4}, to KMIP server " \
           f"{kmip_server_name1} on subsystem {subsystem4}: Successful" in caplog.text
    caplog.clear()
    cli(["namespace", "add", "--subsystem", subsystem4, "--rbd-pool", pool,
         "--rbd-image", image3, "--size", "16MB", "--rbd-create-image"])
    assert f"Adding namespace 1 to {subsystem4}: Successful" in caplog.text
    endpoints = cli_test(["subsystem", "list_kmip_server_endpoints", "--subsystem", subsystem4])
    assert endpoints.status == 0
    assert len(endpoints.endpoints) == 1
    caplog.clear()
    cli(["subsystem", "del_kmip_server_endpoint", "--subsystem", subsystem4, "--address", kmip_addr,
         "--server-name", kmip_server_name1,
         "--port", str(kmip_port4)])
    assert f"Deleting endpoint, with address {kmip_addr}:{kmip_port4}, from KMIP server " \
           f"{kmip_server_name1} on subsystem {subsystem4}: Successful" in caplog.text
    clear_kmip_server_endpoint_keys_cache(kmip_dir1, kmip_addr, kmip_port4)
    endpoints = cli_test(["subsystem", "list_kmip_server_endpoints", "--subsystem", subsystem4])
    assert endpoints.status == 0
    assert len(endpoints.endpoints) == 0
    caplog.clear()
    cli(["namespace", "del", "--subsystem", subsystem4, "--nsid", "1"])
    assert f"Deleting namespace 1 from {subsystem4}: Successful" in caplog.text
    caplog.clear()
    cli(["subsystem", "del", "--subsystem", subsystem4])
    assert f"Deleting subsystem {subsystem4}: Successful" in caplog.text


def test_delete_non_last_server_endpoint(caplog, two_gateways):
    caplog.clear()
    cli(["subsystem", "add", "--subsystem", subsystem5, "--no-group-append"])
    assert f"Adding subsystem {subsystem5}: Successful" in caplog.text
    caplog.clear()
    cli(["subsystem", "add_kmip_server_endpoint", "--subsystem", subsystem5,
         "--address", kmip_addr,
         "--server-name", kmip_server_name1,
         "--port", str(kmip_port5)])
    assert f"Adding an endpoint, with address {kmip_addr}:{kmip_port5}, to KMIP server " \
           f"{kmip_server_name1} on subsystem {subsystem5}: Successful" in caplog.text
    caplog.clear()
    cli(["subsystem", "add_kmip_server_endpoint", "--subsystem", subsystem5,
         "--address", kmip_addr,
         "--server-name", kmip_server_name1,
         "--port", str(kmip_port6)])
    assert f"Adding an endpoint, with address {kmip_addr}:{kmip_port6}, to KMIP server " \
           f"{kmip_server_name1} on subsystem {subsystem5}: Successful" in caplog.text
    endpoints = cli_test(["subsystem", "list_kmip_server_endpoints", "--subsystem", subsystem5])
    assert endpoints.status == 0
    assert len(endpoints.endpoints) == 2
    key_id = add_key_to_kmip_server_endpoint(kmip_dir1, kmip_addr, kmip_port5, "blablabla")
    caplog.clear()
    cli(["namespace", "add", "--subsystem", subsystem5, "--rbd-pool", pool,
         "--rbd-image", image4, "--rbd-create-image", "--size", "16MB",
         "--encryption-format", "luks1", "--key-id", key_id])
    assert f"Adding namespace 1 to {subsystem5}: Successful" in caplog.text
    assert f'encryption_entries: [(format: luks1, key id: {key_id})], encryption_algorithm: ' \
           f'no_algorithm, context: <' in caplog.text
    caplog.clear()
    cli(["subsystem", "del_kmip_server_endpoint", "--subsystem", subsystem5, "--address", kmip_addr,
         "--server-name", kmip_server_name1,
         "--port", str(kmip_port6)])
    assert f"Failure deleting endpoints from KMIP server \"{kmip_server_name1}\" on subsystem " \
           f"{subsystem5}: There are encrypted (or degraded) " \
           f"namespaces in the subsystem. Either delete these namespaces or use the \"force\" " \
           f"parameter." in caplog.text
    endpoints = cli_test(["subsystem", "list_kmip_server_endpoints", "--subsystem", subsystem5])
    assert endpoints.status == 0
    assert len(endpoints.endpoints) == 2
    caplog.clear()
    cli(["subsystem", "del_kmip_server_endpoint", "--subsystem", subsystem5, "--address", kmip_addr,
         "--server-name", kmip_server_name1,
         "--port", str(kmip_port6), "--force"])
    assert f"Deleting endpoint, with address {kmip_addr}:{kmip_port6}, from KMIP server " \
           f"{kmip_server_name1} on subsystem {subsystem5}: Successful" in caplog.text
    assert f"Last endpoint of server \"{kmip_server_name1}\" on subsystem {subsystem5} " \
           f"was deleted." not in caplog.text
    clear_kmip_server_endpoint_keys_cache(kmip_dir1, kmip_addr, kmip_port6)
    endpoints = cli_test(["subsystem", "list_kmip_server_endpoints", "--subsystem", subsystem5])
    assert endpoints.status == 0
    assert len(endpoints.endpoints) == 1
    caplog.clear()
    cli(["subsystem", "del_kmip_server_endpoint", "--subsystem", subsystem5, "--address", kmip_addr,
         "--server-name", kmip_server_name1,
         "--port", str(kmip_port5)])
    assert f"Failure deleting endpoints from KMIP server \"{kmip_server_name1}\" on subsystem " \
           f"{subsystem5}: There are encrypted (or degraded) " \
           f"namespaces in the subsystem. Either delete these namespaces or use the \"force\" " \
           f"parameter." in caplog.text
    endpoints = cli_test(["subsystem", "list_kmip_server_endpoints", "--subsystem", subsystem5])
    assert endpoints.status == 0
    assert len(endpoints.endpoints) == 1
    caplog.clear()
    cli(["subsystem", "del_kmip_server_endpoint", "--subsystem", subsystem5, "--address", kmip_addr,
         "--server-name", kmip_server_name1,
         "--port", str(kmip_port5), "--force"])
    assert f"Deleting endpoints of server \"{kmip_server_name1}\" on {subsystem5} " \
           f"while there are still encrypted (or degraded) namespaces in the subsystem. " \
           f"Will continue as the \"force\" parameter was used." in caplog.text
    look_for_string_from_file(caplog.text, "grpc.py",
                              f"Last endpoint of server \"{kmip_server_name1}\" on "
                              f"subsystem {subsystem5} was deleted.")
    look_for_string_from_file(caplog.text, "cli.py",
                              f"Last endpoint of server \"{kmip_server_name1}\" on "
                              f"subsystem {subsystem5} was deleted.")
    endpoints = cli_test(["subsystem", "list_kmip_server_endpoints", "--subsystem", subsystem5])
    assert endpoints.status == 0
    assert len(endpoints.endpoints) == 0
    clear_kmip_server_endpoint_keys_cache(kmip_dir1, kmip_addr, kmip_port5)
    caplog.clear()
    cli(["namespace", "del", "--subsystem", subsystem5, "--nsid", "1"])
    assert f"Deleting namespace 1 from {subsystem5}: Successful" in caplog.text
    caplog.clear()
    cli(["subsystem", "del", "--subsystem", subsystem5])
    assert f"Deleting subsystem {subsystem5}: Successful" in caplog.text


def test_delete_subsystems(caplog, two_gateways):
    gw, _, _, _ = two_gateways
    found = False
    state = gw.gateway_state.omap.get_state()
    for key, val in state.items():
        if key.startswith(gw.gateway_state.local.KMIP_SERVER_ENDPOINT_PREFIX):
            found = True
            break
    assert found
    caplog.clear()
    cli(["subsystem", "del", "--subsystem", subsystem1, "--force"])
    assert f"Deleting subsystem {subsystem1}: Successful" in caplog.text
    caplog.clear()
    cli(["subsystem", "del", "--subsystem", subsystem2, "--force"])
    assert f"Deleting subsystem {subsystem2}: Successful" in caplog.text
    state = gw.gateway_state.omap.get_state()
    for key, val in state.items():
        assert not key.startswith(gw.gateway_state.local.KMIP_SERVER_ENDPOINT_PREFIX)


def test_wrong_key_id_no_verification(caplog, two_gateways):
    gwA, _, gwB, _ = two_gateways
    configA = gwA.gateway_rpc.config
    configA.config["gateway"]["verify_image_encryption_settings"] = "False"

    caplog.clear()
    gwA.__exit__(None, None, None)
    print("Restarting gateway A")
    time.sleep(90)
    gwA = GatewayServer(configA)
    ceph_utils = CephUtils(configA)
    ceph_utils.execute_ceph_monitor_command(
        "{" + f'"prefix":"nvme-gw create", "id": "{gwA.name}", "pool": "{pool}", '
        f'"group": "{group_name}"' + "}"
    )
    caplog.clear()
    gwA.serve()
    time.sleep(30)
    assert gwA.gateway_rpc.up_and_running
    gwB.__exit__(None, None, None)
    caplog.clear()
    cli(["subsystem", "add", "--subsystem",
         subsystem6, "--no-group-append"])
    assert f"Adding subsystem {subsystem6}: Successful" in caplog.text
    caplog.clear()
    cli(["subsystem", "add_kmip_server_endpoint", "--subsystem",
         subsystem6, "--address", kmip_addr,
         "--server-name", kmip_server_name1,
         "--port", str(kmip_port)])
    assert f"Adding an endpoint, with address {kmip_addr}:{kmip_port}, to KMIP server " \
           f"{kmip_server_name1} on subsystem {subsystem6}: Successful" in caplog.text
    key_id = add_key_to_kmip_server_endpoint(kmip_dir1, kmip_addr, kmip_port, "bla")
    caplog.clear()
    cli(["namespace", "add", "--subsystem", subsystem6, "--rbd-pool", pool,
         "--rbd-image", image7, "--size", "16MB", "--rbd-create-image",
         "--encryption-format", "luks1", "--key-id", key_id])
    wait_for_string(caplog, f"Adding namespace 1 to {subsystem6}: Successful", 5)
    wait_for_string(caplog, f'encryption_entries: [(format: luks1, key id: {key_id})], '
                            f'encryption_algorithm: no_algorithm, context: <', 5)
    caplog.clear()
    cli(["namespace", "del", "--subsystem", subsystem6, "--nsid", "1"])
    assert f"Deleting namespace 1 from {subsystem6}: Successful" in caplog.text
    wrong_key_id = add_key_to_kmip_server_endpoint(kmip_dir1, kmip_addr, kmip_port, "wrong")
    caplog.clear()
    cli(["namespace", "add", "--subsystem", subsystem6, "--rbd-pool", pool,
         "--rbd-image", image7, "--encryption-format", "luks1", "--key-id", wrong_key_id])
    assert f"Failure adding namespace to {subsystem6}: Operation not permitted" in caplog.text
    assert f"Failure adding namespace to {subsystem6}: Wrong passphrase for RBD " \
           f"image {pool}/{image7}" not in caplog.text


def test_wrong_encryption_format_no_verification(caplog, two_gateways):
    key_id = add_key_to_kmip_server_endpoint(kmip_dir1, kmip_addr, kmip_port, "bla")
    caplog.clear()
    cli(["namespace", "add", "--subsystem", subsystem6, "--rbd-pool", pool,
         "--rbd-image", image7, "--encryption-format", "luks2", "--key-id", key_id])
    assert f"Failure adding namespace to {subsystem6}: Operation not permitted" in caplog.text
    assert f"Failure adding namespace to {subsystem6}: RBD " \
           f"image {pool}/{image7} is not formatted for encryption or " \
           f"is formatted using the wrong encryption format" not in caplog.text


def test_plain_image_no_verification(caplog, two_gateways):
    key_id = add_key_to_kmip_server_endpoint(kmip_dir1, kmip_addr, kmip_port, "bla")
    caplog.clear()
    cli(["namespace", "add", "--subsystem", subsystem6, "--rbd-pool", pool,
         "--rbd-image", image8, "--size", "16MB", "--rbd-create-image"])
    wait_for_string(caplog, f"Adding namespace 1 to {subsystem6}: Successful", 5)
    caplog.clear()
    cli(["namespace", "del", "--subsystem", subsystem6, "--nsid", "1"])
    assert f"Deleting namespace 1 from {subsystem6}: Successful" in caplog.text
    caplog.clear()
    cli(["namespace", "add", "--subsystem", subsystem6, "--rbd-pool", pool,
         "--rbd-image", image8, "--encryption-format", "luks1", "--key-id", key_id])
    assert f"Failure adding namespace to {subsystem6}: Operation not permitted" in caplog.text
    assert f"Failure adding namespace to {subsystem6}: RBD " \
           f"image {pool}/{image8} is not formatted for encryption or " \
           f"is formatted using the wrong encryption format" not in caplog.text


def test_use_none_encryption_format(caplog, two_gateways):
    _, stub, _, _ = two_gateways
    enc_entries = [pb2.encryption_entry(format=0)]
    req = pb2.namespace_add_req(subsystem_nqn=subsystem6,
                                rbd_pool_name=pool,
                                rbd_image_name=image9,
                                block_size=512,
                                create_image=True,
                                size=16777216,
                                encryption_entries=enc_entries)
    caplog.clear()
    ret = stub.namespace_add(req)
    assert ret.status == 0
    assert "Received request to add namespace" in caplog.text
    assert "subsystem_add_ns: 1" in caplog.text
    assert "Encryption formats are all set to None, discarding encryption" in caplog.text
    caplog.clear()
    cli(["--format", "json", "namespace", "list", "--subsystem", subsystem6, "--nsid", "1"])
    assert '"nsid": 1' in caplog.text
    assert '"format": "none"' in caplog.text
    assert '"key_id": ""' in caplog.text
    assert '"encryption_algorithm"' not in caplog.text
    caplog.clear()
    cli(["namespace", "del", "--subsystem", subsystem6, "--nsid", "1"])
    assert f"Deleting namespace 1 from {subsystem6}: Successful" in caplog.text
    caplog.clear()
    cli(["namespace", "add", "--subsystem", subsystem6, "--rbd-pool", pool, "--rbd-image", image9])
    assert f"Adding namespace 1 to {subsystem6}: Successful" in caplog.text
