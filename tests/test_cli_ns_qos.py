import pytest
from control.server import GatewayServer
from control.cli import main as cli
from control.cephutils import CephUtils
import grpc
from control.proto import gateway_pb2_grpc as pb2_grpc
import copy
import time
import os

image = "mytestdevimage"
pool = "rbd"
subsystem = "nqn.2016-06.io.spdk:cnode1"
config = "ceph-nvmeof.conf"
group_name = "GROUPNAME"


@pytest.fixture(scope="module")
def two_gateways(config):
    """Sets up and tears down two Gateways"""
    nameA = "GatewayAA"
    nameB = "GatewayBB"
    sockA = f"spdk_{nameA}.sock"
    sockB = f"spdk_{nameB}.sock"
    config.config["gateway-logs"]["log_level"] = "debug"
    config.config["gateway"]["group"] = group_name
    config.config["gateway"]["state_update_notify"] = "False"
    config.config["gateway"]["state_update_interval_sec"] = "60"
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
    configB.config["spdk"]["rpc_socket_name"] = sockB
    portB = portA + 2
    discPortB = configB.getint("discovery", "port") + 1
    configB.config["gateway"]["port"] = str(portB)
    configB.config["discovery"]["port"] = str(discPortB)
    if os.cpu_count() >= 4:
        configB.config["spdk"]["tgt_cmd_extra_args"] = "--lcores (2-3)"
    else:
        configB.config["spdk"]["tgt_cmd_extra_args"] = "--disable-cpumask-locks"

    ceph_utils = CephUtils(config)
    ceph_utils.execute_ceph_monitor_command(
        "{" + '"prefix":"config set", "who": "mon", '
        '"name": "mon_nvmeofgw_default_ha_mode", "value": "0"' + "}"
    )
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
    pb2_grpc.GatewayStub(channelA)
    channelB = grpc.insecure_channel(f"{addr}:{portB}")
    pb2_grpc.GatewayStub(channelB)

    return gatewayA.gateway_rpc, gatewayB.gateway_rpc


def test_change_namespace_qos(caplog, two_gateways):
    gwA, gwB = two_gateways
    portA = gwA.config.config["gateway"]["port"]
    portB = gwB.config.config["gateway"]["port"]
    caplog.clear()
    cli(["subsystem", "add", "--subsystem", subsystem, "--no-group-append"])
    assert f"Adding subsystem {subsystem}: Successful" in caplog.text
    caplog.clear()
    cli(["namespace", "add", "--subsystem", subsystem, "--rbd-pool", pool,
         "--rbd-image", image, "--size", "16MB", "--rbd-create-image"])
    assert f"Adding namespace 1 to {subsystem}: Successful" in caplog.text
    time.sleep(120)
    caplog.clear()
    cli(["--server-port", portA, "--format", "json", "namespace", "list", "--subsystem", subsystem])
    assert '"nsid": 1,' in caplog.text
    assert '"rw_ios_per_second": "0"' in caplog.text
    assert '"rw_mbytes_per_second": "0"' in caplog.text
    assert '"r_mbytes_per_second": "0"' in caplog.text
    assert '"w_mbytes_per_second": "0"' in caplog.text
    caplog.clear()
    cli(["--server-port", portB, "--format", "json", "namespace", "list", "--subsystem", subsystem])
    assert '"nsid": 1,' in caplog.text
    assert '"rw_ios_per_second": "0"' in caplog.text
    assert '"rw_mbytes_per_second": "0"' in caplog.text
    assert '"r_mbytes_per_second": "0"' in caplog.text
    assert '"w_mbytes_per_second": "0"' in caplog.text
    caplog.clear()
    cli(["namespace", "set_qos", "--subsystem", subsystem,
         "--nsid", "1", "--rw-ios-per-second", "2000", "--rw-megabytes-per-second", "30",
         "--r-megabytes-per-second", "40", "--w-megabytes-per-second", "50"])
    assert f"Setting QOS limits of namespace 1 in {subsystem}: Successful" in caplog.text
    caplog.clear()
    cli(["--server-port", portA, "--format", "json", "namespace", "list", "--subsystem", subsystem])
    assert '"nsid": 1,' in caplog.text
    assert '"rw_ios_per_second": "2000"' in caplog.text
    assert '"rw_mbytes_per_second": "30"' in caplog.text
    assert '"r_mbytes_per_second": "40"' in caplog.text
    assert '"w_mbytes_per_second": "50"' in caplog.text
    caplog.clear()
    cli(["--server-port", portB, "--format", "json", "namespace", "list", "--subsystem", subsystem])
    assert '"nsid": 1,' in caplog.text
    assert '"rw_ios_per_second": "0"' in caplog.text
    assert '"rw_mbytes_per_second": "0"' in caplog.text
    assert '"r_mbytes_per_second": "0"' in caplog.text
    assert '"w_mbytes_per_second": "0"' in caplog.text
    time.sleep(120)
    caplog.clear()
    cli(["--server-port", portB, "--format", "json", "namespace", "list", "--subsystem", subsystem])
    assert '"nsid": 1,' in caplog.text
    assert '"rw_ios_per_second": "2000"' in caplog.text
    assert '"rw_mbytes_per_second": "30"' in caplog.text
    assert '"r_mbytes_per_second": "40"' in caplog.text
    assert '"w_mbytes_per_second": "50"' in caplog.text
