import pytest
from control.server import GatewayServer
from control.cli import main as cli
from control.cli import main_test as cli_test
from control.cephutils import CephUtils
import grpc
from control.proto import gateway_pb2_grpc as pb2_grpc
import copy
import time
import os

addr = "127.0.0.1"
addr2 = "::1"
addr_subnet1 = f'{addr}/24'
addr_subnet2 = f'{addr2}/128'
addr_subnet3 = f'{addr}/8'
addr_subnet4 = f'{addr}/16'
addr_subnet5 = f'{addr}/10'
addr_subnet6 = f'{addr2}/64'
image = "mytestdevimage"
pool = "rbd"
subsystem = "nqn.2016-06.io.spdk:cnode1"
config = "ceph-nvmeof.conf"
group_name = "GROUPNAME"
dhchap1 = "DHHC-1:00:MWPqcx1Ug1debg8fPIGpkqbQhLcYUt39k7UWirkblaKEH1kE:"
dhchap2 = "DHHC-1:01:x7ecfGgIdOEl+J5cJ9JcZHOS2By2Me6eDJUnrsT9MVrCWRYV:"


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
    config.config["gateway"]["abort_on_update_error"] = "False"
    config.config["gateway"]["listener_network_masks"] = f"{addr_subnet5}, {addr_subnet6}"
    gwaddr = config.get("gateway", "addr")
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

    channelA = grpc.insecure_channel(f"{gwaddr}:{portA}")
    pb2_grpc.GatewayStub(channelA)
    channelB = grpc.insecure_channel(f"{gwaddr}:{portB}")
    pb2_grpc.GatewayStub(channelB)

    return gatewayA, gatewayB


def test_change_subsystem_attributes(caplog, two_gateways):
    _, gatewayB = two_gateways
    portB = gatewayB.gateway_rpc.config.config["gateway"]["port"]
    caplog.clear()
    cli(["subsystem", "add", "--subsystem", subsystem, "--dhchap-key", dhchap1,
         "--max-namespaces", "128", "--no-group-append", "--use-group-config-network-masks"])
    assert f"Adding subsystem {subsystem}: Successful" in caplog.text
    assert f"Received request to create subsystem {subsystem}, enable_ha: True, max_namespaces:" \
           f" 128, no group append: True, network mask: [], use group config network" \
           f" masks: True, port: 0, secure listeners: False, model name: , " \
           f"context: <" in caplog.text
    time.sleep(90)
    assert f"Received request to create subsystem {subsystem}, enable_ha: True, max_namespaces:" \
           f" 128, no group append: True, network mask: [], use group config network" \
           f" masks: True, port: 0, secure listeners: False, model name: , " \
           f"context: None" in caplog.text
    caplog.clear()
    subls = cli_test(["subsystem", "list"])
    assert subls.status == 0
    assert len(subls.subsystems) == 1
    assert subls.subsystems[0].nqn == subsystem
    assert subls.subsystems[0].has_dhchap_key
    assert subls.subsystems[0].use_group_config_network_masks
    assert len(subls.subsystems[0].network_mask) == 2
    assert subls.subsystems[0].network_mask[0] == addr_subnet5
    assert subls.subsystems[0].network_mask[1] == addr_subnet6
    caplog.clear()
    cli(["subsystem", "del_key", "--subsystem", subsystem])
    assert f"Deleting DH-HMAC-CHAP key for subsystem {subsystem}: Successful" in caplog.text
    cli(["subsystem", "set_use_group_config_network_masks", "--subsystem", subsystem,
         "--use-group-config-network-masks", "false"])
    assert f"Disabled group config network masks for subsystem {subsystem}: " \
           f"Successful" in caplog.text
    cli(["subsystem", "add_network", "--subsystem", subsystem, "--network-mask", addr_subnet1])
    assert f"Adding network mask {addr_subnet1} to subsystem {subsystem}: Successful" in caplog.text
    cli(["subsystem", "add_network", "--subsystem", subsystem, "--network-mask", addr_subnet2])
    assert f"Adding network mask {addr_subnet2} to subsystem {subsystem}: Successful" in caplog.text
    cli(["subsystem", "add_network", "--subsystem", subsystem, "--network-mask", addr_subnet3])
    assert f"Adding network mask {addr_subnet3} to subsystem {subsystem}: Successful" in caplog.text
    cli(["subsystem", "add_network", "--subsystem", subsystem, "--network-mask", addr_subnet4])
    assert f"Adding network mask {addr_subnet4} to subsystem {subsystem}: Successful" in caplog.text
    assert f"Received request to delete inband authentication key for subsystem {subsystem}, " \
           f"context: <" in caplog.text
    assert f"Received request to disable group config network masks for subsystem {subsystem}, " \
           f"context: <" in caplog.text
    assert f"Received request to add network to subsystem {subsystem}, network mask: " \
           f"{addr_subnet1}, context: <" in caplog.text
    assert f"Received request to add network to subsystem {subsystem}, network mask: " \
           f"{addr_subnet2}, context: <" in caplog.text
    assert f"Received request to add network to subsystem {subsystem}, network mask: " \
           f"{addr_subnet3}, context: <" in caplog.text
    assert f"Received request to add network to subsystem {subsystem}, network mask: " \
           f"{addr_subnet4}, context: <" in caplog.text
    time.sleep(90)
    assert f"Received request to delete subsystem {subsystem}" not in caplog.text
    assert f"Received request to create subsystem {subsystem}" not in caplog.text
    assert f"Received request to delete inband authentication key for subsystem {subsystem}, " \
           f"context: None" in caplog.text
    assert f"Received request to disable group config network masks for subsystem {subsystem}, " \
           f"context: None" in caplog.text
    assert f"Received request to add network to subsystem {subsystem}, network mask: " \
           f"{addr_subnet1}, context: None" in caplog.text
    assert f"Received request to add network to subsystem {subsystem}, network mask: " \
           f"{addr_subnet2}, context: None" in caplog.text
    assert f"Received request to add network to subsystem {subsystem}, network mask: " \
           f"{addr_subnet3}, context: None" in caplog.text
    assert f"Received request to add network to subsystem {subsystem}, network mask: " \
           f"{addr_subnet4}, context: None" in caplog.text
    caplog.clear()
    subls = cli_test(["subsystem", "list"])
    assert subls.status == 0
    assert len(subls.subsystems) == 1
    assert subls.subsystems[0].nqn == subsystem
    assert not subls.subsystems[0].has_dhchap_key
    assert not subls.subsystems[0].use_group_config_network_masks
    assert len(subls.subsystems[0].network_mask) == 4
    assert addr_subnet1 in {subls.subsystems[0].network_mask[i] for i in range(4)}
    assert addr_subnet2 in {subls.subsystems[0].network_mask[i] for i in range(4)}
    assert addr_subnet3 in {subls.subsystems[0].network_mask[i] for i in range(4)}
    assert addr_subnet4 in {subls.subsystems[0].network_mask[i] for i in range(4)}
    assert addr_subnet5 not in {subls.subsystems[0].network_mask[i] for i in range(4)}
    caplog.clear()
    subls = cli_test(["--server-port", portB, "subsystem", "list"])
    assert subls.status == 0
    assert len(subls.subsystems) == 1
    assert subls.subsystems[0].nqn == subsystem
    assert not subls.subsystems[0].has_dhchap_key
    assert not subls.subsystems[0].use_group_config_network_masks
    assert len(subls.subsystems[0].network_mask) == 4
    assert addr_subnet1 in {subls.subsystems[0].network_mask[i] for i in range(4)}
    assert addr_subnet2 in {subls.subsystems[0].network_mask[i] for i in range(4)}
    assert addr_subnet3 in {subls.subsystems[0].network_mask[i] for i in range(4)}
    assert addr_subnet4 in {subls.subsystems[0].network_mask[i] for i in range(4)}
    assert addr_subnet5 not in {subls.subsystems[0].network_mask[i] for i in range(4)}


def test_change_subsystem_attributes_again(caplog, two_gateways):
    _, gatewayB = two_gateways
    portB = gatewayB.gateway_rpc.config.config["gateway"]["port"]
    caplog.clear()
    cli(["subsystem", "change_key", "--subsystem", subsystem, "--dhchap-key", dhchap2])
    assert f"Changing DH-HMAC-CHAP key for subsystem {subsystem}: Successful" in caplog.text
    cli(["subsystem", "del_network", "--subsystem", subsystem, "--network-mask", addr_subnet1])
    assert f"Deleting network mask {addr_subnet1} from subsystem {subsystem}: " \
           f"Successful" in caplog.text
    cli(["subsystem", "del_network", "--subsystem", subsystem, "--network-mask", addr_subnet2])
    assert f"Deleting network mask {addr_subnet2} from subsystem {subsystem}: " \
           f"Successful" in caplog.text
    cli(["subsystem", "del_network", "--subsystem", subsystem, "--network-mask", addr_subnet3])
    assert f"Deleting network mask {addr_subnet3} from subsystem {subsystem}: " \
           f"Successful" in caplog.text
    cli(["subsystem", "del_network", "--subsystem", subsystem, "--network-mask", addr_subnet4])
    assert f"Deleting network mask {addr_subnet4} from subsystem {subsystem}: " \
           f"Successful" in caplog.text
    cli(["subsystem", "set_use_group_config_network_masks", "--subsystem", subsystem,
         "--use-group-config-network-masks", "true"])
    assert f"Enabled group config network masks for subsystem {subsystem}: " \
           f"Successful" in caplog.text
    assert f"Received request to change inband authentication key for subsystem {subsystem}, " \
           f"context: <" in caplog.text
    assert f"Received request to delete network from subsystem {subsystem}, network mask: " \
           f"{addr_subnet1}, context: <" in caplog.text
    assert f"Received request to delete network from subsystem {subsystem}, network mask: " \
           f"{addr_subnet2}, context: <" in caplog.text
    assert f"Received request to delete network from subsystem {subsystem}, network mask: " \
           f"{addr_subnet3}, context: <" in caplog.text
    assert f"Received request to delete network from subsystem {subsystem}, network mask: " \
           f"{addr_subnet4}, context: <" in caplog.text
    assert f"Received request to enable group config network masks for subsystem {subsystem}, " \
           f"context: <" in caplog.text
    time.sleep(90)
    assert f"Received request to delete subsystem {subsystem}" not in caplog.text
    assert f"Received request to create subsystem {subsystem}" not in caplog.text
    assert f"Received request to change inband authentication key for subsystem {subsystem}, " \
           f"context: None" in caplog.text
    assert f"Received request to delete network from subsystem {subsystem}, network mask: " \
           f"{addr_subnet1}, context: None" in caplog.text
    assert f"Received request to delete network from subsystem {subsystem}, network mask: " \
           f"{addr_subnet2}, context: None" in caplog.text
    assert f"Received request to delete network from subsystem {subsystem}, network mask: " \
           f"{addr_subnet3}, context: None" in caplog.text
    assert f"Received request to delete network from subsystem {subsystem}, network mask: " \
           f"{addr_subnet4}, context: None" in caplog.text
    assert f"Received request to enable group config network masks for subsystem {subsystem}, " \
           f"context: None" in caplog.text
    caplog.clear()
    cli(["--format", "json", "subsystem", "list"])
    assert f'"nqn": "{subsystem}"' in caplog.text
    assert '"has_dhchap_key": true' in caplog.text
    assert '"use_group_config_network_masks": true' in caplog.text
    assert f'"{addr_subnet5}"' in caplog.text
    assert f'"{addr_subnet6}"' in caplog.text
    assert f'"{addr_subnet1}"' not in caplog.text
    assert f'"{addr_subnet2}"' not in caplog.text
    assert f'"{addr_subnet3}"' not in caplog.text
    assert f'"{addr_subnet4}"' not in caplog.text
    caplog.clear()
    cli(["--server-port", portB, "--format", "json", "subsystem", "list"])
    assert f'"nqn": "{subsystem}"' in caplog.text
    assert '"has_dhchap_key": true' in caplog.text
    assert '"use_group_config_network_masks": true' in caplog.text
    assert f'"{addr_subnet5}"' in caplog.text
    assert f'"{addr_subnet6}"' in caplog.text
    assert f'"{addr_subnet1}"' not in caplog.text
    assert f'"{addr_subnet2}"' not in caplog.text
    assert f'"{addr_subnet3}"' not in caplog.text
    assert f'"{addr_subnet4}"' not in caplog.text


def test_changing_network_masks(caplog, two_gateways):
    _, gatewayB = two_gateways
    portB = gatewayB.gateway_rpc.config.config["gateway"]["port"]
    caplog.clear()
    cli(["subsystem", "set_use_group_config_network_masks", "--subsystem", subsystem,
         "--use-group-config-network-masks", "false"])
    assert f"Disabled group config network masks for subsystem {subsystem}: " \
           f"Successful" in caplog.text
    caplog.clear()
    cli(["subsystem", "add_network", "--subsystem", subsystem, "--network-mask", addr_subnet1])
    assert f"Adding network mask {addr_subnet1} to subsystem {subsystem}: Successful" in caplog.text
    cli(["subsystem", "add_network", "--subsystem", subsystem, "--network-mask", addr_subnet2])
    assert f"Adding network mask {addr_subnet2} to subsystem {subsystem}: Successful" in caplog.text
    assert f"Received request to add network to subsystem {subsystem}, network mask: " \
           f"{addr_subnet1}, context: <" in caplog.text
    assert f"Received request to add network to subsystem {subsystem}, network mask: " \
           f"{addr_subnet2}, context: <" in caplog.text
    time.sleep(90)
    assert f"Received request to delete subsystem {subsystem}" not in caplog.text
    assert f"Received request to create subsystem {subsystem}" not in caplog.text
    assert f"Received request to add network to subsystem {subsystem}, network mask: " \
           f"{addr_subnet1}, context: None" in caplog.text
    assert f"Received request to add network to subsystem {subsystem}, network mask: " \
           f"{addr_subnet2}, context: None" in caplog.text
    caplog.clear()
    cli(["--format", "json", "subsystem", "list"])
    assert f'"nqn": "{subsystem}"' in caplog.text
    assert f'"{addr_subnet1}"' in caplog.text
    assert f'"{addr_subnet2}"' in caplog.text
    assert f'"{addr_subnet3}"' not in caplog.text
    assert f'"{addr_subnet4}"' not in caplog.text
    caplog.clear()
    cli(["--server-port", portB, "--format", "json", "subsystem", "list"])
    assert f'"nqn": "{subsystem}"' in caplog.text
    assert f'"{addr_subnet1}"' in caplog.text
    assert f'"{addr_subnet2}"' in caplog.text
    assert f'"{addr_subnet3}"' not in caplog.text
    assert f'"{addr_subnet4}"' not in caplog.text
    caplog.clear()
    cli(["subsystem", "add_network", "--subsystem", subsystem, "--network-mask", addr_subnet3])
    assert f"Adding network mask {addr_subnet3} to subsystem {subsystem}: Successful" in caplog.text
    cli(["subsystem", "add_network", "--subsystem", subsystem, "--network-mask", addr_subnet4])
    assert f"Adding network mask {addr_subnet4} to subsystem {subsystem}: Successful" in caplog.text
    cli(["subsystem", "del_network", "--subsystem", subsystem, "--network-mask", addr_subnet1])
    assert f"Deleting network mask {addr_subnet1} from subsystem {subsystem}: " \
           f"Successful" in caplog.text
    cli(["subsystem", "del_network", "--subsystem", subsystem, "--network-mask", addr_subnet2])
    assert f"Deleting network mask {addr_subnet2} from subsystem {subsystem}: " \
           f"Successful" in caplog.text
    assert f"Received request to add network to subsystem {subsystem}, network mask: " \
           f"{addr_subnet3}, context: <" in caplog.text
    assert f"Received request to add network to subsystem {subsystem}, network mask: " \
           f"{addr_subnet4}, context: <" in caplog.text
    assert f"Received request to delete network from subsystem {subsystem}, network mask: " \
           f"{addr_subnet1}, context: <" in caplog.text
    assert f"Received request to delete network from subsystem {subsystem}, network mask: " \
           f"{addr_subnet2}, context: <" in caplog.text
    time.sleep(90)
    assert f"Received request to delete subsystem {subsystem}" not in caplog.text
    assert f"Received request to create subsystem {subsystem}" not in caplog.text
    assert f"Received request to add network to subsystem {subsystem}, network mask: " \
           f"{addr_subnet3}, context: None" in caplog.text
    assert f"Received request to add network to subsystem {subsystem}, network mask: " \
           f"{addr_subnet4}, context: None" in caplog.text
    assert f"Received request to delete network from subsystem {subsystem}, network mask: " \
           f"{addr_subnet1}, context: None" in caplog.text
    assert f"Received request to delete network from subsystem {subsystem}, network mask: " \
           f"{addr_subnet2}, context: None" in caplog.text
    caplog.clear()
    cli(["--format", "json", "subsystem", "list"])
    assert f'"nqn": "{subsystem}"' in caplog.text
    assert f'"{addr_subnet1}"' not in caplog.text
    assert f'"{addr_subnet2}"' not in caplog.text
    assert f'"{addr_subnet3}"' in caplog.text
    assert f'"{addr_subnet4}"' in caplog.text
    caplog.clear()
    cli(["--server-port", portB, "--format", "json", "subsystem", "list"])
    assert f'"nqn": "{subsystem}"' in caplog.text
    assert f'"{addr_subnet1}"' not in caplog.text
    assert f'"{addr_subnet2}"' not in caplog.text
    assert f'"{addr_subnet3}"' in caplog.text
    assert f'"{addr_subnet4}"' in caplog.text


def test_add_and_remove_of_network_mask(caplog, two_gateways):
    gatewayA, gatewayB = two_gateways
    portB = gatewayB.gateway_rpc.config.config["gateway"]["port"]
    caplog.clear()
    cli(["--format", "json", "subsystem", "list"])
    assert f'"nqn": "{subsystem}"' in caplog.text
    assert f'"{addr_subnet1}"' not in caplog.text
    assert f'"{addr_subnet2}"' not in caplog.text
    assert f'"{addr_subnet3}"' in caplog.text
    assert f'"{addr_subnet4}"' in caplog.text
    caplog.clear()
    cli(["--server-port", portB, "--format", "json", "subsystem", "list"])
    assert f'"nqn": "{subsystem}"' in caplog.text
    assert f'"{addr_subnet1}"' not in caplog.text
    assert f'"{addr_subnet2}"' not in caplog.text
    assert f'"{addr_subnet3}"' in caplog.text
    assert f'"{addr_subnet4}"' in caplog.text
    caplog.clear()
    cli(["subsystem", "del_network", "--subsystem", subsystem, "--network-mask", addr_subnet3])
    assert f"Deleting network mask {addr_subnet3} from subsystem {subsystem}: " \
           f"Successful" in caplog.text
    cli(["subsystem", "del_network", "--subsystem", subsystem, "--network-mask", addr_subnet4])
    assert f"Deleting network mask {addr_subnet4} from subsystem {subsystem}: " \
           f"Successful" in caplog.text
    cli(["subsystem", "add_network", "--subsystem", subsystem, "--network-mask", addr_subnet1])
    assert f"Adding network mask {addr_subnet1} to subsystem {subsystem}: Successful" in caplog.text
    time.sleep(90)
    assert f"Received request to add network to subsystem {subsystem}, network mask: " \
           f"{addr_subnet1}, context: None" in caplog.text
    assert f"Received request to delete network from subsystem {subsystem}, network mask: " \
           f"{addr_subnet3}, context: None" in caplog.text
    assert f"Received request to delete network from subsystem {subsystem}, network mask: " \
           f"{addr_subnet4}, context: None" in caplog.text
    assert f"Received request to delete TCP listener of host {gatewayA.gateway_rpc.gateway_name} " \
           f"for subsystem {subsystem} at {addr}:4420" in caplog.text
    assert f"Received request to delete TCP listener of host {gatewayB.gateway_rpc.gateway_name} " \
           f"for subsystem {subsystem} at {addr}:4420" not in caplog.text
    assert f"Keeping 1 auto-listener(s) for nqn.2016-06.io.spdk:cnode1: ['{addr}'] still " \
           f"covered by remaining network masks ['{addr_subnet1}']" in caplog.text
    caplog.clear()
    cli(["--format", "json", "subsystem", "list"])
    assert f'"nqn": "{subsystem}"' in caplog.text
    assert f'"{addr_subnet1}"' in caplog.text
    assert f'"{addr_subnet2}"' not in caplog.text
    assert f'"{addr_subnet3}"' not in caplog.text
    assert f'"{addr_subnet4}"' not in caplog.text
    caplog.clear()
    cli(["--server-port", portB, "--format", "json", "subsystem", "list"])
    assert f'"nqn": "{subsystem}"' in caplog.text
    assert f'"{addr_subnet1}"' in caplog.text
    assert f'"{addr_subnet2}"' not in caplog.text
    assert f'"{addr_subnet3}"' not in caplog.text
    assert f'"{addr_subnet4}"' not in caplog.text


def test_remove_network_mask_and_set_group_config(caplog, two_gateways):
    gatewayA, gatewayB = two_gateways
    portB = gatewayB.gateway_rpc.config.config["gateway"]["port"]
    caplog.clear()
    subls = cli_test(["subsystem", "list"])
    assert subls.status == 0
    assert len(subls.subsystems) == 1
    assert subls.subsystems[0].nqn == subsystem
    assert not subls.subsystems[0].use_group_config_network_masks
    assert len(subls.subsystems[0].network_mask) == 1
    assert subls.subsystems[0].network_mask[0] == addr_subnet1
    caplog.clear()
    subls = cli_test(["--server-port", portB, "subsystem", "list"])
    assert subls.status == 0
    assert len(subls.subsystems) == 1
    assert subls.subsystems[0].nqn == subsystem
    assert not subls.subsystems[0].use_group_config_network_masks
    assert len(subls.subsystems[0].network_mask) == 1
    assert subls.subsystems[0].network_mask[0] == addr_subnet1
    caplog.clear()
    cli(["subsystem", "del_network", "--subsystem", subsystem, "--network-mask", addr_subnet1])
    assert f"Deleting network mask {addr_subnet1} from subsystem {subsystem}: " \
           f"Successful" in caplog.text
    cli(["subsystem", "set_use_group_config_network_masks", "--subsystem", subsystem,
         "--use-group-config-network-masks", "true"])
    assert f"Enabled group config network masks for subsystem {subsystem}: " \
           f"Successful" in caplog.text
    time.sleep(90)
    assert f"Received request to delete network from subsystem {subsystem}, network mask: " \
           f"{addr_subnet1}, context: <" in caplog.text
    assert f"Received request to enable group config network masks for subsystem {subsystem}, " \
           f"context: <" in caplog.text
    assert f"Received request to delete network from subsystem {subsystem}, network mask: " \
           f"{addr_subnet1}, context: None" in caplog.text
    assert f"Received request to enable group config network masks for subsystem {subsystem}, " \
           f"context: None" in caplog.text
    assert f"Received request to delete TCP listener of host {gatewayA.gateway_rpc.gateway_name} " \
           f"for subsystem {subsystem} at {addr}:4420" in caplog.text
    assert f"Received request to delete TCP listener of host {gatewayB.gateway_rpc.gateway_name} " \
           f"for subsystem {subsystem} at {addr}:4420" not in caplog.text
    assert f"Keeping auto-listener for {subsystem}: {addr} as it's covered by the gateway group " \
           f"config's listener network masks" in caplog.text
    assert f"Skip deleting listener at {addr}:4420 for {subsystem}: not a tracked " \
           f"auto-listener" not in caplog.text
    caplog.clear()
    subls = cli_test(["subsystem", "list"])
    assert subls.status == 0
    assert len(subls.subsystems) == 1
    assert subls.subsystems[0].nqn == subsystem
    assert subls.subsystems[0].use_group_config_network_masks
    assert len(subls.subsystems[0].network_mask) == 2
    assert subls.subsystems[0].network_mask[0] == addr_subnet5
    assert subls.subsystems[0].network_mask[1] == addr_subnet6
    caplog.clear()
    subls = cli_test(["--server-port", portB, "subsystem", "list"])
    assert subls.status == 0
    assert len(subls.subsystems) == 1
    assert subls.subsystems[0].nqn == subsystem
    assert subls.subsystems[0].use_group_config_network_masks
    assert len(subls.subsystems[0].network_mask) == 2
    assert subls.subsystems[0].network_mask[0] == addr_subnet5
    assert subls.subsystems[0].network_mask[1] == addr_subnet6
