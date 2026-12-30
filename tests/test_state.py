import pytest
import time
import rados
import threading
from google.protobuf import json_format
from control.state import LocalGatewayState, OmapGatewayState, GatewayStateHandler, GatewayState
from control.proto import gateway_pb2 as pb2


@pytest.fixture
def ioctx(omap_state, config):
    """Opens IO context to ceph pool."""
    ioctx = omap_state.open_rados_connection(config)
    yield ioctx
    ioctx.close()


@pytest.fixture
def local_state():
    """Returns local state object."""
    return LocalGatewayState()


@pytest.fixture
def omap_state(config):
    """Sets up and tears down OMAP state object."""
    omap = OmapGatewayState(config, None, "test")
    omap.delete_state()
    yield omap
    omap.delete_state()


def add_key(ioctx, key, value, version, omap_name, omap_version_key):
    """Adds key to the specified OMAP and sets version number."""
    with rados.WriteOpCtx() as write_op:
        ioctx.set_omap(write_op, (key,), (value,))
        ioctx.set_omap(write_op, (omap_version_key,), (str(version),))
        ioctx.operate_write_op(write_op, omap_name)


def remove_key(ioctx, key, version, omap_name, omap_version_key):
    """Removes key from the specified OMAP."""
    with rados.WriteOpCtx() as write_op:
        ioctx.remove_omap_keys(write_op, (key,))
        ioctx.set_omap(write_op, (omap_version_key,), (str(version),))
        ioctx.operate_write_op(write_op, omap_name)


def test_state_polling_update(config, ioctx, local_state, omap_state):
    """Confirms periodic polling of the OMAP for updates."""

    update_counter = 0

    def _state_polling_update(update, is_add_req, break_interval):
        nonlocal update_counter
        update_counter += 1
        for k, v in update.items():
            # Check for addition
            if update_counter == 1:
                assert is_add_req is True
                assert k == key
                assert v.decode("utf-8") == "add"
            # Check for two-step change
            if update_counter == 2:
                assert is_add_req is False
                assert k == key
                assert v.decode("utf-8") == "changed"
            if update_counter == 3:
                assert is_add_req is True
                assert k == key
                assert v.decode("utf-8") == "changed"
            # Check for removal
            if update_counter == 4:
                assert is_add_req is False
                assert k == key
            assert update_counter < 5

    version = 1
    update_interval_sec = 1
    state = GatewayStateHandler(config, local_state, omap_state,
                                _state_polling_update, "test")
    state.update_interval = update_interval_sec
    state.use_notify = False
    key = "namespace_test"
    state.start_update()

    # Add namespace key to OMAP and update version number
    version += 1
    add_key(ioctx, key, "add", version, omap_state.omap_name,
            omap_state.OMAP_VERSION_KEY)
    time.sleep(update_interval_sec + 1)  # Allow time for polling

    # Change namespace key and update version number
    version += 1
    add_key(ioctx, key, "changed", version, omap_state.omap_name,
            omap_state.OMAP_VERSION_KEY)
    time.sleep(update_interval_sec + 1)  # Allow time for polling

    # Remove namespace key and update version number
    version += 1
    remove_key(ioctx, key, version, omap_state.omap_name,
               omap_state.OMAP_VERSION_KEY)
    time.sleep(update_interval_sec + 1)  # Allow time for polling

    assert update_counter == 4


def test_state_notify_update(config, ioctx, local_state, omap_state):
    """Confirms use of OMAP watch/notify for updates."""

    update_counter = 0
    notify_event = threading.Event()      # Event to signal when notify is called

    def _state_notify_update(update, is_add_req, break_interval):
        nonlocal update_counter
        update_counter += 1
        elapsed = time.time() - start
        assert elapsed < update_interval_sec
        for k, v in update.items():
            # Check for addition
            if update_counter == 1:
                assert is_add_req is True
                assert k == key
                assert v.decode("utf-8") == "add"
            # Check for two-step change
            if update_counter == 2:
                assert is_add_req is False
                assert k == key
                assert v.decode("utf-8") == "changed"
            if update_counter == 3:
                assert is_add_req is True
                assert k == key
                assert v.decode("utf-8") == "changed"
            # Check for removal
            if update_counter == 4:
                assert is_add_req is False
                assert k == key
            assert update_counter < 5
        notify_event.set()  # Signal that notify was called

    version = 1
    update_interval_sec = 10
    state = GatewayStateHandler(config, local_state, omap_state,
                                _state_notify_update, None, "test")
    key = "namespace_test"
    state.update_interval = update_interval_sec
    state.use_notify = True
    start = time.time()
    state.start_update()

    # Add namespace key to OMAP and update version number
    version += 1
    add_key(ioctx, key, "add", version, omap_state.omap_name,
            omap_state.OMAP_VERSION_KEY)
    assert (ioctx.notify(omap_state.omap_name))  # Send notify signal
    # Wait for the notify to be triggered
    assert notify_event.wait(update_interval_sec - 0.5)
    notify_event.clear()  # Reset the event for the next notification
    assert update_counter == 1

    # Change namespace key and update version number
    version += 1
    add_key(ioctx, key, "changed", version, omap_state.omap_name,
            omap_state.OMAP_VERSION_KEY)
    assert (ioctx.notify(omap_state.omap_name))  # Send notify signal
    # Wait for the notify to be triggered
    assert notify_event.wait(update_interval_sec - 0.5)
    notify_event.clear()  # Reset the event for the next notification
    assert update_counter == 3

    # Remove namespace key and update version number
    version += 1
    remove_key(ioctx, key, version, omap_state.omap_name,
               omap_state.OMAP_VERSION_KEY)
    assert (ioctx.notify(omap_state.omap_name))  # Send notify signal
    # Wait for the notify to be triggered
    assert notify_event.wait(update_interval_sec - 0.5)
    notify_event.clear()  # Reset the event for the next notification
    assert update_counter == 4

    # any wait interval smaller than update_interval_sec = 10 should be good
    # to test notify capability
    elapsed = time.time() - start
    wait_interval = update_interval_sec - elapsed - 0.5
    assert wait_interval > 0
    assert wait_interval < update_interval_sec
    time.sleep(wait_interval)

    # expect 4 updates: addition, two-step change and removal
    # registered before update_interval_sec
    assert update_counter == 4
    elapsed = time.time() - start
    assert elapsed < update_interval_sec


def test_remove_namespace_keeps_other_namespaces(local_state):
    """Confirms removing a namespace keeps the keys of other namespaces."""

    subsystem = "nqn.2016-06.io.spdk:cnode1"
    for nsid in ["1", "10", "11"]:
        local_state.add_namespace(subsystem, nsid, "ns")
        local_state.add_namespace_qos(subsystem, nsid, "qos")
        local_state.add_namespace_refresh_size(subsystem, nsid)

    local_state.remove_namespace(subsystem, "1")

    state = local_state.get_state()
    assert GatewayState.build_namespace_qos_key(subsystem, "1") not in state
    assert GatewayState.build_namespace_refresh_size_key(subsystem, "1") not in state
    for nsid in ["10", "11"]:
        assert GatewayState.build_namespace_qos_key(subsystem, nsid) in state
        assert GatewayState.build_namespace_refresh_size_key(subsystem, nsid) in state


class FakeOmapState:
    """Returns a fixed OMAP state to GatewayStateHandler.update()."""

    OMAP_VERSION_KEY = "omap_version"

    def __init__(self, state, version, local_version):
        self.ioctx = True
        self.state = dict(state)
        self.state[self.OMAP_VERSION_KEY] = str(version)
        self.local_version = local_version

    def get_state(self, allow_abort_on_error=True):
        return dict(self.state)

    def get_local_version(self):
        return self.local_version

    def set_local_version(self, version):
        self.local_version = version


def subsystem_entry(subsystem, **fields):
    req = pb2.create_subsystem_req(subsystem_nqn=subsystem,
                                   serial_number="Ceph00000000000001", **fields)
    return json_format.MessageToJson(req, preserving_proto_field_name=True,
                                     including_default_value_fields=True)


@pytest.mark.parametrize("old_fields, new_fields, expected_calls", [
    # group config network masks disabled and then a network mask added
    ({"use_group_config_network_masks": True},
     {"use_group_config_network_masks": False, "network_mask": ["10.0.0.0/24"]},
     [("use-group", True, True, []),
      ("net-add", False, False, [])]),
    # DH-HMAC-CHAP key changed and a network mask replaced
    ({"dhchap_key": "keyA", "network_mask": ["10.1.0.0/24"]},
     {"dhchap_key": "keyB", "network_mask": ["10.0.0.0/24"]},
     [("net-add", False, False, ["10.1.0.0/24"]),
      ("net-del", False, False, ["10.1.0.0/24", "10.0.0.0/24"]),
      ("key", True, False, ["10.0.0.0/24"])]),
    # network mask deleted and then group config network masks enabled
    ({"use_group_config_network_masks": False, "network_mask": ["10.1.0.0/24"]},
     {"use_group_config_network_masks": True},
     [("net-del", False, False, ["10.1.0.0/24"]),
      ("use-group", True, False, [])]),
])
def test_update_subsystem_several_changes(config, local_state,
                                          old_fields, new_fields, expected_calls):
    """Confirms a peer applies several subsystem changes from one update without
       deleting and re-creating the subsystem, and validates each against the
       subsystem entry as it is after the previous one."""

    subsystem = "nqn.2016-06.io.spdk:cnode1"
    subsystem_key = GatewayState.build_subsystem_key(subsystem)
    namespace_key = GatewayState.build_namespace_key(subsystem, 1)
    kinds = {
        GatewayState.SUBSYSTEM_PREFIX: "subsystem",
        GatewayState.SUBSYSTEM_USE_GROUP_CONFIG_NETWORK_MASKS_PREFIX: "use-group",
        GatewayState.SUBSYSTEM_NETWORK_ADD_PREFIX: "net-add",
        GatewayState.SUBSYSTEM_NETWORK_DEL_PREFIX: "net-del",
        GatewayState.SUBSYSTEM_KEY_PREFIX: "key",
    }
    calls = []

    def _record_update(update, is_add_req, break_interval):
        for key in update:
            entry = json_format.Parse(local_state.get_state()[subsystem_key],
                                      pb2.create_subsystem_req(),
                                      ignore_unknown_fields=True)
            kind = [kinds[p] for p in kinds if key.startswith(p)]
            calls.append((kind[0] if kind else key, is_add_req,
                          entry.use_group_config_network_masks,
                          list(entry.network_mask)))

    local_state.reset({subsystem_key: subsystem_entry(subsystem, **old_fields),
                       namespace_key: "ns"})
    omap = FakeOmapState({subsystem_key: subsystem_entry(subsystem, **new_fields),
                          namespace_key: "ns"}, 2, 1)
    state = GatewayStateHandler(config, local_state, omap, _record_update, None, "test")
    assert state.update()

    assert calls == expected_calls
    assert omap.get_local_version() == 2
    assert local_state.get_state() == omap.get_state()
