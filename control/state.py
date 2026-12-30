#
#  Copyright (c) 2021 International Business Machines
#  All rights reserved.
#
#  SPDX-License-Identifier: LGPL-3.0-or-later
#
#  Authors: anita.shekar@ibm.com, sandy.kaur@ibm.com
#

import time
import threading
import rados
import errno
import os
import contextlib
import copy
from typing import Dict
from collections import defaultdict
from abc import ABC, abstractmethod
from .utils import GatewayLogger
from .utils import GatewayUtils
from .utils import GatewayUtilsCrypto
from google.protobuf import json_format
from .proto import gateway_pb2 as pb2


class GatewayState(ABC):
    """Persists gateway NVMeoF target state.

    Class attributes:
        X_PREFIX: Key prefix for key of type "X"
    """

    OMAP_KEY_DELIMITER = "_"
    NAMESPACE_PREFIX = "namespace" + OMAP_KEY_DELIMITER
    SUBSYSTEM_PREFIX = "subsystem" + OMAP_KEY_DELIMITER
    SUBSYSTEM_NETWORK_MASK = "network-mask-subsystem" + OMAP_KEY_DELIMITER
    SUBSYSTEM_NETWORK_ADD_PREFIX = "net-add-subsystem" + OMAP_KEY_DELIMITER
    SUBSYSTEM_NETWORK_DEL_PREFIX = "net-del-subsystem" + OMAP_KEY_DELIMITER
    SUBSYSTEM_KEY_PREFIX = "key-subsystem" + OMAP_KEY_DELIMITER
    SUBSYSTEM_USE_GROUP_CONFIG_NETWORK_MASKS_PREFIX = \
        "use-group-config-network-masks-subsystem" + OMAP_KEY_DELIMITER
    HOST_PREFIX = "host" + OMAP_KEY_DELIMITER
    CONNECTED_HOST_PREFIX = "connected-del-host" + OMAP_KEY_DELIMITER
    HOST_KEY_PREFIX = "key-host" + OMAP_KEY_DELIMITER
    LISTENER_PREFIX = "listener" + OMAP_KEY_DELIMITER
    NAMESPACE_QOS_PREFIX = "qos" + OMAP_KEY_DELIMITER
    NAMESPACE_LB_GROUP_PREFIX = "lbgroup" + OMAP_KEY_DELIMITER
    NAMESPACE_HOST_PREFIX = "ns-host" + OMAP_KEY_DELIMITER
    NAMESPACE_VISIBILITY_ON_PREFIX = "ns-visibility-on" + OMAP_KEY_DELIMITER
    NAMESPACE_VISIBILITY_OFF_PREFIX = "ns-visibility-off" + OMAP_KEY_DELIMITER
    NAMESPACE_LOCATION_PREFIX = "ns-location" + OMAP_KEY_DELIMITER
    NAMESPACE_TRASH_IMAGE_PREFIX = "ns-trash-image" + OMAP_KEY_DELIMITER
    NAMESPACE_AUTO_RESIZE_PREFIX = "ns-auto-resize" + OMAP_KEY_DELIMITER
    NAMESPACE_REFRESH_SIZE_PREFIX = "ns-refresh-size" + OMAP_KEY_DELIMITER
    KMIP_SERVER_ENDPOINT_PREFIX = "kmip-server-endpoint" + OMAP_KEY_DELIMITER
    UPDATE_TRIGGER_PREFIX = "update-trigger"

    def is_key_element_valid(s: str) -> bool:
        if not isinstance(s, str):
            return False
        if GatewayState.OMAP_KEY_DELIMITER in s:
            return False
        return True

    def build_namespace_key(subsystem_nqn: str, nsid) -> str:
        key = GatewayState.NAMESPACE_PREFIX + subsystem_nqn + GatewayState.OMAP_KEY_DELIMITER
        if nsid is not None:
            key += str(nsid)
        return key

    def build_namespace_lbgroup_key(subsystem_nqn: str, nsid) -> str:
        key = GatewayState.NAMESPACE_LB_GROUP_PREFIX + subsystem_nqn + \
            GatewayState.OMAP_KEY_DELIMITER
        if nsid is not None:
            key += str(nsid)
        return key

    def build_namespace_visibility_on_key(subsystem_nqn: str, nsid) -> str:
        key = GatewayState.NAMESPACE_VISIBILITY_ON_PREFIX + subsystem_nqn + \
            GatewayState.OMAP_KEY_DELIMITER
        if nsid is not None:
            key += str(nsid)
        return key

    def build_namespace_visibility_off_key(subsystem_nqn: str, nsid) -> str:
        key = GatewayState.NAMESPACE_VISIBILITY_OFF_PREFIX + subsystem_nqn + \
            GatewayState.OMAP_KEY_DELIMITER
        if nsid is not None:
            key += str(nsid)
        return key

    def build_namespace_visibility_key(visibility: bool, subsystem_nqn: str, nsid) -> str:
        return GatewayState.build_namespace_visibility_on_key(subsystem_nqn, nsid) if visibility \
            else GatewayState.build_namespace_visibility_off_key(subsystem_nqn, nsid)

    def build_namespace_location_key(subsystem_nqn: str, nsid) -> str:
        key = GatewayState.NAMESPACE_LOCATION_PREFIX + subsystem_nqn + \
            GatewayState.OMAP_KEY_DELIMITER
        if nsid is not None:
            key += str(nsid)
        return key

    def build_namespace_trash_image_key(subsystem_nqn: str, nsid) -> str:
        key = GatewayState.NAMESPACE_TRASH_IMAGE_PREFIX + subsystem_nqn + \
            GatewayState.OMAP_KEY_DELIMITER
        if nsid is not None:
            key += str(nsid)
        return key

    def build_namespace_auto_resize_key(subsystem_nqn: str, nsid) -> str:
        key = GatewayState.NAMESPACE_AUTO_RESIZE_PREFIX + subsystem_nqn + \
            GatewayState.OMAP_KEY_DELIMITER
        if nsid is not None:
            key += str(nsid)
        return key

    def build_namespace_refresh_size_key(subsystem_nqn: str, nsid: str) -> str:
        key = GatewayState.NAMESPACE_REFRESH_SIZE_PREFIX + subsystem_nqn + \
            GatewayState.OMAP_KEY_DELIMITER
        if nsid is not None:
            key += str(nsid)
        return key

    def build_namespace_qos_key(subsystem_nqn: str, nsid) -> str:
        key = GatewayState.NAMESPACE_QOS_PREFIX + subsystem_nqn + GatewayState.OMAP_KEY_DELIMITER
        if nsid is not None:
            key += str(nsid)
        return key

    def build_namespace_host_key(subsystem_nqn: str, nsid, host: str) -> str:
        key = GatewayState.NAMESPACE_HOST_PREFIX + subsystem_nqn + GatewayState.OMAP_KEY_DELIMITER
        if nsid is not None:
            key += str(nsid) + GatewayState.OMAP_KEY_DELIMITER
            if host:
                key += host
        return key

    def build_subsystem_key(subsystem_nqn: str) -> str:
        return GatewayState.SUBSYSTEM_PREFIX + subsystem_nqn

    def build_host_key(subsystem_nqn: str, host_nqn: str) -> str:
        key = GatewayState.HOST_PREFIX + subsystem_nqn + GatewayState.OMAP_KEY_DELIMITER
        if host_nqn is not None:
            key += host_nqn
        return key

    def build_connected_host_key(subsystem_nqn: str, host_nqn: str, salt: str = None) -> str:
        key = GatewayState.CONNECTED_HOST_PREFIX + subsystem_nqn + GatewayState.OMAP_KEY_DELIMITER
        if host_nqn is not None:
            key += host_nqn + GatewayState.OMAP_KEY_DELIMITER
            if salt:
                key += salt
        return key

    def convert_connected_host_key_to_host_key(key: str) -> str:
        if (not key) or (not key.startswith(GatewayState.CONNECTED_HOST_PREFIX)):
            return None
        key = key.removeprefix(GatewayState.CONNECTED_HOST_PREFIX)
        parts = key.split(GatewayState.OMAP_KEY_DELIMITER)
        if len(parts) == 2:
            return GatewayState.HOST_PREFIX + key
        elif len(parts) == 3:
            return GatewayState.HOST_PREFIX + GatewayState.OMAP_KEY_DELIMITER.join(parts[:2])
        return None

    def build_host_key_key(subsystem_nqn: str, host_nqn: str) -> str:
        key = GatewayState.HOST_KEY_PREFIX + subsystem_nqn + GatewayState.OMAP_KEY_DELIMITER
        if host_nqn is not None:
            key += host_nqn
        return key

    def build_subsystem_key_key(subsystem_nqn: str) -> str:
        return GatewayState.SUBSYSTEM_KEY_PREFIX + subsystem_nqn

    def build_subsystem_use_group_config_network_masks_key(subsystem_nqn: str) -> str:
        return GatewayState.SUBSYSTEM_USE_GROUP_CONFIG_NETWORK_MASKS_PREFIX + subsystem_nqn

    def build_subsystem_network_mask_key(subsystem_nqn: str) -> str:
        return GatewayState.SUBSYSTEM_NETWORK_MASK + subsystem_nqn

    def build_subsystem_network_add_key(subsystem_nqn: str, network: str) -> str:
        key = GatewayState.SUBSYSTEM_NETWORK_ADD_PREFIX + GatewayState.OMAP_KEY_DELIMITER + \
            subsystem_nqn + GatewayState.OMAP_KEY_DELIMITER
        if network is not None:
            key += network
        return key

    def build_subsystem_network_del_key(subsystem_nqn: str, network: str) -> str:
        key = GatewayState.SUBSYSTEM_NETWORK_DEL_PREFIX + GatewayState.OMAP_KEY_DELIMITER + \
            subsystem_nqn + GatewayState.OMAP_KEY_DELIMITER
        if network is not None:
            key += network
        return key

    def build_partial_listener_key(subsystem_nqn: str, host: str) -> str:
        key = GatewayState.LISTENER_PREFIX + subsystem_nqn + GatewayState.OMAP_KEY_DELIMITER
        if host:
            key += host + GatewayState.OMAP_KEY_DELIMITER
        return key

    def build_listener_key_suffix(host: str, trtype: str, traddr: str, trsvcid: int) -> str:
        if host:
            return host + \
                GatewayState.OMAP_KEY_DELIMITER + trtype + GatewayState.OMAP_KEY_DELIMITER + \
                traddr + GatewayState.OMAP_KEY_DELIMITER + str(trsvcid)
        if trtype:
            return trtype + \
                GatewayState.OMAP_KEY_DELIMITER + traddr + \
                GatewayState.OMAP_KEY_DELIMITER + str(trsvcid)
        return traddr + \
            GatewayState.OMAP_KEY_DELIMITER + str(trsvcid)

    def build_listener_key(subsystem_nqn: str, host: str, trtype: str,
                           traddr: str, trsvcid: int) -> str:
        return GatewayState.build_partial_listener_key(subsystem_nqn, host) + \
            GatewayState.build_listener_key_suffix(None, trtype, traddr, str(trsvcid))

    def build_kmip_server_endpoint_key(subsystem_nqn: str,
                                       name: str,
                                       address: str,
                                       port: int) -> str:
        key = GatewayState.KMIP_SERVER_ENDPOINT_PREFIX + subsystem_nqn
        key += GatewayState.OMAP_KEY_DELIMITER
        if name is not None:
            key += name + GatewayState.OMAP_KEY_DELIMITER
            if address is not None:
                key += address + GatewayState.OMAP_KEY_DELIMITER
                if port:
                    key += str(port)
        return key

    @abstractmethod
    def get_state(self, allow_abort_on_error=True) -> Dict[str, str]:
        """Returns the state dictionary."""
        pass

    @abstractmethod
    def _add_key(self, key: str, val: str):
        """Adds key to state data store."""
        pass

    @abstractmethod
    def _remove_key(self, key: str):
        """Removes key from state data store."""
        pass

    def add_namespace(self, subsystem_nqn: str, nsid: str, val: str):
        """Adds a namespace to the state data store."""
        key = GatewayState.build_namespace_key(subsystem_nqn, nsid)
        self._add_key(key, val)

    def remove_namespace(self, subsystem_nqn: str, nsid: str):
        """Removes a namespace from the state data store."""
        key = GatewayState.build_namespace_key(subsystem_nqn, nsid)
        self._remove_key(key)

        # Delete all keys related to the namespace
        state = self.get_state()
        for key in list(state.keys()):
            # Separate if to several statements to keep flake8 happy
            if key == GatewayState.build_namespace_qos_key(subsystem_nqn, nsid):
                self._remove_key(key)
            elif key.startswith(GatewayState.build_namespace_host_key(subsystem_nqn, nsid, "")):
                self._remove_key(key)
            elif key == GatewayState.build_namespace_refresh_size_key(subsystem_nqn, nsid):
                self._remove_key(key)

    def add_namespace_qos(self, subsystem_nqn: str, nsid: str, val: str):
        """Adds namespace's QOS settings to the state data store."""
        key = GatewayState.build_namespace_qos_key(subsystem_nqn, nsid)
        self._add_key(key, val)

    def remove_namespace_qos(self, subsystem_nqn: str, nsid: str):
        """Removes namespace's QOS settings from the state data store."""
        key = GatewayState.build_namespace_qos_key(subsystem_nqn, nsid)
        self._remove_key(key)

    def add_namespace_refresh_size(self, subsystem_nqn: str, nsid: str):
        """Adds namespace's refresh size request to the state data store."""

        key = GatewayState.build_namespace_refresh_size_key(subsystem_nqn, nsid)
        self._add_key(key, str(time.time()))

    def remove_namespace_refresh_size(self, subsystem_nqn: str, nsid: str):
        """Removes namespace's refresh size request from the state data store."""
        key = GatewayState.build_namespace_refresh_size_key(subsystem_nqn, nsid)
        self._remove_key(key)

    def add_namespace_host(self, subsystem_nqn: str, nsid: str, host: str, val: str):
        """Adds namespace's host to the state data store."""
        key = GatewayState.build_namespace_host_key(subsystem_nqn, nsid, host)
        self._add_key(key, val)

    def remove_namespace_host(self, subsystem_nqn: str, nsid: str, host: str):
        """Removes namespace's host from the state data store."""
        key = GatewayState.build_namespace_host_key(subsystem_nqn, nsid, host)
        self._remove_key(key)

    def add_subsystem(self, subsystem_nqn: str, val: str):
        """Adds a subsystem to the state data store."""
        key = GatewayState.build_subsystem_key(subsystem_nqn)
        self._add_key(key, val)

    def remove_subsystem(self, subsystem_nqn: str):
        """Removes a subsystem from the state data store."""
        key = GatewayState.build_subsystem_key(subsystem_nqn)
        self._remove_key(key)

        # Delete all keys related to subsystem
        state = self.get_state()
        for key in list(state.keys()):
            # Separate if to several statements to keep flake8 happy
            if key.startswith(GatewayState.build_namespace_key(subsystem_nqn, None)):
                self._remove_key(key)
            elif key.startswith(GatewayState.build_namespace_qos_key(subsystem_nqn, None)):
                self._remove_key(key)
            elif key.startswith(GatewayState.build_namespace_host_key(subsystem_nqn, None, "")):
                self._remove_key(key)
            elif key.startswith(GatewayState.build_namespace_refresh_size_key(subsystem_nqn, None)):
                self._remove_key(key)
            elif key.startswith(GatewayState.build_host_key(subsystem_nqn, None)):
                self._remove_key(key)
            elif key.startswith(GatewayState.build_connected_host_key(subsystem_nqn, None, None)):
                self._remove_key(key)
            elif key.startswith(GatewayState.build_partial_listener_key(subsystem_nqn, None)):
                self._remove_key(key)
            elif key.startswith(GatewayState.build_kmip_server_endpoint_key(subsystem_nqn,
                                                                            None, None, 0)):
                self._remove_key(key)

    def add_host(self, subsystem_nqn: str, host_nqn: str, val: str):
        """Adds a host to the state data store."""
        key = GatewayState.build_host_key(subsystem_nqn, host_nqn)
        self._add_key(key, val)

    def remove_host(self, subsystem_nqn: str, host_nqn: str):
        """Removes a host from the state data store."""
        state = self.get_state()
        key = GatewayState.build_host_key(subsystem_nqn, host_nqn)
        if key in state.keys():
            self._remove_key(key)

        # Delete all keys related to the host
        state = self.get_state()
        for key in list(state.keys()):
            if key.startswith(GatewayState.build_host_key_key(subsystem_nqn, host_nqn)):
                self._remove_key(key)

    def add_connected_host(self, subsystem_nqn: str, host_nqn: str, salt: str, val: str):
        """Adds a connected host indication to the state data store."""
        # As we add salt to the key, the add wouldn't override existing keys, so do it here
        self.remove_connected_host(subsystem_nqn, host_nqn)
        key = GatewayState.build_connected_host_key(subsystem_nqn, host_nqn, salt)
        self._add_key(key, val)

    def remove_connected_host(self, subsystem_nqn: str, host_nqn: str):
        """Removes a connected host indication from the state data store."""
        state = self.get_state()
        key_prefix = GatewayState.build_connected_host_key(subsystem_nqn, host_nqn, None)
        for key in list(state.keys()):
            if key.startswith(key_prefix):
                self._remove_key(key)
            elif (key + GatewayState.OMAP_KEY_DELIMITER) == key_prefix:
                self._remove_key(key)

    def add_kmip_server_endpoint(self,
                                 subsystem_nqn: str,
                                 name: str,
                                 address: str,
                                 port: int,
                                 val: str):
        """Adds a KMIP server endpoint to the state data store."""
        key = GatewayState.build_kmip_server_endpoint_key(subsystem_nqn, name, address, port)
        self._add_key(key, val)

    def remove_kmip_server_endpoint(self, subsystem_nqn: str, name: str, address: str, port: int):
        """Removes a KMIP server endpoint from the state data store."""
        key = GatewayState.build_kmip_server_endpoint_key(subsystem_nqn, name, address, port)
        self._remove_key(key)

    def add_listener(self, subsystem_nqn: str, gateway: str, trtype: str,
                     traddr: str, trsvcid: int, val: str):
        """Adds a listener to the state data store."""
        key = GatewayState.build_listener_key(subsystem_nqn, gateway, trtype, traddr, trsvcid)
        self._add_key(key, val)

    def remove_listener(self, subsystem_nqn: str, gateway: str, trtype: str,
                        traddr: str, trsvcid: int):
        """Removes a listener from the state data store."""
        state = self.get_state()
        key = GatewayState.build_listener_key(subsystem_nqn, gateway, trtype, traddr, trsvcid)
        if key in state.keys():
            self._remove_key(key)

    @abstractmethod
    def delete_state(self):
        """Deletes state data store."""
        pass


class LocalGatewayState(GatewayState):
    """Records gateway NVMeoF target state in a dictionary.

    Instance attributes:
        state: Local gateway NVMeoF target state
    """

    def __init__(self):
        self.state = {}

    def get_state(self, allow_abort_on_error=True) -> Dict[str, str]:
        """Returns local state dictionary."""
        return self.state.copy()

    def _add_key(self, key: str, val: str):
        """Adds key and value to the local state dictionary."""
        self.state[key] = val

    def _remove_key(self, key: str):
        """Removes key from the local state dictionary."""
        self.state.pop(key)

    def delete_state(self):
        """Deletes contents of local state dictionary."""
        self.state.clear()

    def reset(self, omap_state):
        """Resets dictionary with OMAP state."""
        self.state = omap_state


class ReleasedLock:
    def __init__(self, lock: threading.Lock):
        self.lock = lock
        assert self.lock.locked(), "Lock must be locked when creating ReleasedLock instance"

    def __enter__(self):
        self.lock.release()
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self.lock.acquire()


class OmapLock:
    OMAP_FILE_LOCK_NAME = "omap_file_lock"
    OMAP_FILE_LOCK_COOKIE_PREFIX = "omap_file_cookie"
    EXCLUSIVE_LOCK_NAME = "exclusive"
    SHARED_LOCK_NAME = "shared"

    changes_lock = threading.RLock()
    no_read_lock_warning_displayed = False
    ignore_errors_warning_displayed = False
    exclusive_lock_timestamp = 0
    locked_by = {}
    lock_cookie = []

    def __init__(self, gateway_state, rpc_lock: threading.Lock) -> None:
        self.logger = gateway_state.logger
        self.omap_state = gateway_state.omap
        self.omap_state.omap_lock = self
        self.gateway_state = gateway_state
        self.rpc_lock = rpc_lock
        self.logger.debug(f"Init OMAP lock, cookie: {self.build_omap_lock_cookie()}, thread: "
                          f"{threading.get_native_id()}, self: {hex(id(self))}")
        self.omap_file_lock_duration = self.omap_state.config.getint_with_default(
            "gateway",
            "omap_file_lock_duration",
            40)
        self.omap_file_update_reloads = self.omap_state.config.getint_with_default(
            "gateway",
            "omap_file_update_reloads",
            10)
        self.omap_file_update_attempts = self.omap_state.config.getint_with_default(
            "gateway",
            "omap_file_update_attempts",
            500)
        self.omap_file_lock_retries = self.omap_state.config.getint_with_default(
            "gateway",
            "omap_file_lock_retries",
            30)
        self.omap_file_lock_retry_sleep_interval = self.omap_state.config.getfloat_with_default(
            "gateway",
            "omap_file_lock_retry_sleep_interval",
            1.0)
        # This is a development flag, in case we run into issues with the read lock in the field
        self.omap_file_lock_on_read = self.omap_state.config.getboolean_with_default(
            "gateway",
            "omap_file_lock_on_read",
            True)
        if not self.omap_file_lock_on_read and not OmapLock.no_read_lock_warning_displayed:
            self.logger.warning("Will not lock OMAP for read, this might cause using an "
                                "inconsistent state when big OMAP file are used")
            with OmapLock.changes_lock:
                OmapLock.no_read_lock_warning_displayed = True
        # This is an option for development, normally we shouldn't get errors on unlock so
        # the flag shouldn't make a difference. There might be case in which for some reason
        # we take too long to handle something and the RBD unlocked the lock in the middle
        # of the processing. The deafult is to abort the gateway in such case. If we looked
        # into the case and decided there was no problem, or we want to continue anyway we
        # can either increase the duration of the lock (omap_file_lock_duration) or set this
        # flag to False, which will cause the gateway to just display an error message and
        # continue. We might also get an error on read unlock for some unknown reason,
        # this is not a critical condition so we can just set the flag to False to let
        # the gate continue.
        self.omap_file_ignore_unlock_errors = self.omap_state.config.getboolean_with_default(
            "gateway",
            "omap_file_ignore_unlock_errors",
            False)
        if self.omap_file_ignore_unlock_errors:
            if not OmapLock.ignore_errors_warning_displayed:
                self.logger.warning("OMAP unlock errors will be ignored, the gateway will continue")
                with OmapLock.changes_lock:
                    OmapLock.ignore_errors_warning_displayed = True

        self.lock_start_time = 0.0
        # This is used for testing purposes only. To allow us testing locking
        # from two gateways at the same time
        self.omap_file_disable_unlock = self.omap_state.config.getboolean_with_default(
            "gateway",
            "omap_file_disable_unlock",
            False)
        if self.omap_file_disable_unlock:
            self.logger.warning("Will not unlock OMAP file for testing purposes")
            self.omap_file_disable_exclusive_unlock = True
        else:
            self.omap_file_disable_exclusive_unlock = \
                self.omap_state.config.getboolean_with_default("gateway",
                                                               "omap_file_disable_exclusive_unlock",
                                                               False)
            if self.omap_file_disable_exclusive_unlock:
                self.logger.warning("Will not unlock OMAP file exclusive locks "
                                    "for testing purposes")

    @classmethod
    def is_exclusively_locked(cls) -> bool:
        return cls.exclusive_lock_timestamp > 0

    def build_omap_lock_cookie(self, exclusive_lock=True, cookie_suffix=None) -> str:
        if cookie_suffix:
            cookie_suffix = str(cookie_suffix) + "_"
        else:
            cookie_suffix = ""

        cookie_prefix = f"{OmapLock.OMAP_FILE_LOCK_COOKIE_PREFIX}_" \
                        f"{hex(id(self))}_{os.getpid()}_{threading.get_native_id()}_" \
                        f"{cookie_suffix}"

        if exclusive_lock:
            omap_lock_cookie = f"{cookie_prefix}" \
                               f"{OmapLock.EXCLUSIVE_LOCK_NAME}"
        else:
            omap_lock_cookie = f"{cookie_prefix}" \
                               f"{OmapLock.SHARED_LOCK_NAME}"

        return omap_lock_cookie

    #
    # We pass the context from the different functions here. It should point to a real object
    # in case we come from a real resource changing function, resulting from a CLI command. It
    # will be None in case we come from an automatic update which is done because the local
    # state is out of date. In case context is None, that is we're in the middle of an update
    # we should not try to lock the OMAP file as the code will not try to make changes there,
    # only the local SPDK calls are done in such a case.
    #
    def get_omap_lock_to_use(self, context):
        if context:
            return OmapWriteGuard(self)
        return contextlib.suppress()

    #
    # This function accepts a function in which there is Omap locking. It will execute this function
    # and in case the Omap is not current, will reload it and try again
    #
    def execute_omap_locking_function(self, grpc_func, omap_locking_func, request, context):
        reload_count = 0
        for i in range(0, self.omap_file_update_reloads + 1):
            need_to_update = False
            try:
                rc = grpc_func(omap_locking_func, request, context)
                if reload_count > 0:
                    self.logger.debug(f"Succeeded to execute {omap_locking_func.__name__} "
                                      f"under OMAP file lock after {reload_count} reload "
                                      f"attempt(s) of OMAP file")
                return rc
            except OSError as err:
                if err.errno == errno.EAGAIN:
                    need_to_update = True
                else:
                    raise
            except Exception:
                raise

            assert need_to_update
            update_ok = False
            if self.omap_file_update_reloads > 0:
                for j in range(self.omap_file_update_attempts):
                    update_ok = self.gateway_state.update()
                    reload_count += 1
                    if update_ok:
                        break
                    time.sleep(0.5)
                if update_ok:
                    if j > 3:
                        self.logger.debug(f"Succeeded to run update() after {j + 1} attempt(s)")

        assert need_to_update
        raise RuntimeError(f"Unable to execute function under OMAP file lock after reloading "
                           f"{reload_count} times, exiting")

    def omap_lockers_count(self):
        lockers_info = None
        try:
            lockers_info = self.omap_state.ioctx.list_lockers(self.omap_state.omap_name,
                                                              OmapLock.OMAP_FILE_LOCK_NAME)
        except AttributeError:
            self.logger.warning("list_lockers() is not implemented in this version")
            return (0, None)
        except Exception:
            self.logger.exception("error in list_lockers()")
            return (0, None)

        self.logger.debug(f"lockers_info for {self.omap_state.omap_name} "
                          f"{OmapLock.OMAP_FILE_LOCK_NAME}: {lockers_info}, "
                          f"id: {self.omap_state.id_text}")
        assert lockers_info, "Return value from list_lockers() shouldn't be empty"

        tag = None
        exclusive = False
        lockers = []
        try:
            tag = lockers_info["tag"]
            exclusive = lockers_info["exclusive"]
            lockers = lockers_info["lockers"]
        except Exception:
            self.logger.exception(f"error parsing list_lockers() result: {lockers_info}")
        if exclusive and len(lockers) > 1:
            self.logger.error(f"We shouldn't have {len(lockers)} exclusive "
                              f"locks at the same time")
        if exclusive:
            if tag:
                self.logger.warning(f"We got a \"{tag}\" tag for the "
                                    f"{OmapLock.EXCLUSIVE_LOCK_NAME} "
                                    f"lock and not an empty one")
        else:
            if tag and tag != self.OMAP_FILE_LOCK_TAG:
                self.logger.warning(f"We got a \"{tag}\" tag for the "
                                    f"{OmapLock.SHARED_LOCK_NAME} "
                                    f"lock instead of {OmapLock.OMAP_FILE_LOCK_TAG}")

        return (len(lockers), exclusive)

    def lock_omap(self, verify_versions=True, lock_exclusive=True, cookie_suffix=None):
        got_lock = False
        if lock_exclusive:
            assert self.rpc_lock and self.rpc_lock.locked(), \
                "The RPC lock is not locked for exclusive OMAP lock."

        if self.omap_file_lock_duration <= 0:
            raise RuntimeError("Lock duration set to 0, should not try to lock OMAP")

        if not self.omap_state.ioctx:
            self.logger.warning("Not locking OMAP as Rados connection is closed")
            raise RuntimeError("An attempt to lock OMAP file after Rados connection was closed")

        if lock_exclusive:
            lock_kind = OmapLock.EXCLUSIVE_LOCK_NAME
            if self.did_the_exclusive_lock_expire():
                raise RuntimeError("Can't lock OMAP, there is an expired exclusive lock")
        else:
            lock_kind = OmapLock.SHARED_LOCK_NAME

        lock_cookie = self.build_omap_lock_cookie(lock_exclusive, cookie_suffix)
        i = 0
        while i <= self.omap_file_lock_retries:
            if not self.gateway_state.update_is_active_lock.locked():
                i += 1

            try:
                if lock_exclusive:
                    self.omap_state.ioctx.lock_exclusive(self.omap_state.omap_name,
                                                         self.OMAP_FILE_LOCK_NAME,
                                                         lock_cookie,
                                                         "OMAP file changes lock",
                                                         self.omap_file_lock_duration, 0)
                else:
                    self.omap_state.ioctx.lock_shared(self.omap_state.omap_name,
                                                      self.OMAP_FILE_LOCK_NAME,
                                                      lock_cookie,
                                                      "",
                                                      "OMAP file changes lock",
                                                      self.omap_file_lock_duration, 0)
                got_lock = True
                self.logger.debug(f"Locked OMAP {lock_kind}, thread id: "
                                  f"{threading.get_native_id()},"
                                  f" id: {self.omap_state.id_text}, cookie: "
                                  f"{lock_cookie}")
                if i > 0:
                    self.logger.info(f"Succeeded to lock OMAP file ({lock_kind}) "
                                     f"after {i} retries")
                break
            except rados.ObjectExists:
                self.logger.debug(f"OMAP was already locked by {OmapLock.locked_by} "
                                  f", thread id: {threading.get_native_id()}, id: "
                                  f"{self.omap_state.id_text}, cookie: "
                                  f"{lock_cookie}")
                if lock_exclusive:
                    raise RuntimeError("An attempt to lock OMAP exclusively twice from "
                                       "the same thread")
                else:
                    assert False, "Shouldn't get an ObjectExists exception for a shared lock"
            except rados.ObjectBusy:
                if not lock_exclusive and self.write_locked_by_me():
                    self.logger.info("No need to lock OMAP for read as we already "
                                     "have it locked for write")
                    raise FileExistsError("already hold write lock")
                if len(OmapLock.locked_by) > 0:
                    self.logger.debug(f"OMAP is locked by {OmapLock.locked_by} with cookie: "
                                      f"{OmapLock.lock_cookie}, thread id: "
                                      f"{threading.get_native_id()}, id: "
                                      f"{self.omap_state.id_text}, cookie: "
                                      f"{lock_cookie}")
                else:
                    self.logger.debug("OMAP is locked by an external locker")
            except AttributeError:
                # We got here beause ioctx was closed before trying to lock
                self.logger.exception("Got an exception trying to lock")
                raise RuntimeError("An attempt to lock OMAP file after Rados connection was closed")
            except Exception:
                self.logger.exception(f"Unable to lock OMAP file ({lock_kind}), exiting")
                raise RuntimeError(f"Unable to lock OMAP file ({lock_kind}), exiting")

            time_to_sleep = self.omap_file_lock_retry_sleep_interval
            if not lock_exclusive:
                time_to_sleep /= 2.0
            self.logger.warning(
                f"The OMAP file is locked, will try again in "
                f"{time_to_sleep} seconds")
            if lock_exclusive:
                with ReleasedLock(self.rpc_lock):
                    time.sleep(time_to_sleep)
            else:
                time.sleep(time_to_sleep)

        if not got_lock:
            self.logger.error(f"Unable to lock OMAP file ({lock_kind}) after "
                              f"{self.omap_file_lock_retries} tries. Exiting!")
            (cnt, is_exc) = self.omap_lockers_count()
            self.logger.debug(f"There are {cnt} active OMAP locks, exclusive: {is_exc}")
            raise RuntimeError(f"Unable to lock OMAP file ({lock_kind})")

        with OmapLock.changes_lock:
            if lock_exclusive:
                if OmapLock.is_exclusively_locked():
                    assert False, \
                        f"Got two exclusive locks, OMAP is locked by " \
                        f"{OmapLock.locked_by} with cookie: " \
                        f"{OmapLock.lock_cookie}, thread id: " \
                        f"{threading.get_native_id()}, id: " \
                        f"{self.omap_state.id_text}, cookie: " \
                        f"{lock_cookie}"
                else:
                    assert not len(OmapLock.locked_by) and not len(OmapLock.lock_cookie), \
                        f"Got exclusive lock with shared locks, OMAP is locked by " \
                        f"{OmapLock.locked_by} with cookie: " \
                        f"{OmapLock.lock_cookie}, thread id: " \
                        f"{threading.get_native_id()}, id: " \
                        f"{self.omap_state.id_text}, cookie: " \
                        f"{lock_cookie}"

            try:
                OmapLock.locked_by[(threading.get_native_id(), lock_kind)] += 1
            except KeyError:
                OmapLock.locked_by[(threading.get_native_id(), lock_kind)] = 1
            if lock_exclusive:
                OmapLock.exclusive_lock_timestamp = time.monotonic()
            OmapLock.lock_cookie.append(lock_cookie)

        if verify_versions:
            omap_version = self.omap_state.get_omap_version()
            local_version = self.omap_state.get_local_version()

            if omap_version > local_version:
                self.logger.warning(f"Local version {local_version} differs from OMAP file "
                                    f"version {omap_version}. The file is not current, will "
                                    f"reload it and try again")
                self.unlock_omap()
                raise OSError(errno.EAGAIN,
                              "Unable to lock OMAP file, file not current",
                              self.omap_state.omap_name)

    def do_unlock_omap(self, lock_cookie, lock_kind=""):
        try:
            self.omap_state.ioctx.unlock(self.omap_state.omap_name,
                                         self.OMAP_FILE_LOCK_NAME,
                                         lock_cookie)
            self.logger.debug(f"OMAP was unlocked, thread id: "
                              f"{threading.get_native_id()}, "
                              f"id: {self.omap_state.id_text}, cookie: "
                              f"{lock_cookie}")
        except rados.ObjectNotFound:
            self.logger.debug(f"OMAP lock not found, thread id: "
                              f"{threading.get_native_id()}, "
                              f"id: {self.omap_state.id_text}, cookie: "
                              f"{lock_cookie}")
            if lock_kind == OmapLock.EXCLUSIVE_LOCK_NAME and self.did_the_exclusive_lock_expire():
                self.logger.warning(f"No such lock, the {lock_kind} lock has expired."
                                    f" Consider enlarging the OMAP lock duration field.")
            else:
                self.logger.error(f"No such lock, the {lock_kind} lock might have expired."
                                  f" Consider enlarging the OMAP lock duration field.")
                if not self.omap_file_ignore_unlock_errors:
                    raise
        except Exception:
            self.logger.exception(f"Unable to {lock_kind} unlock OMAP file")
            if not self.omap_file_ignore_unlock_errors:
                raise

    def unlock_omap(self, unlock_exclusive=True, cookie_suffix=None):
        if self.omap_file_disable_unlock:
            self.logger.warning("OMAP file unlock was disabled, will not unlock file")
            return

        if unlock_exclusive and self.omap_file_disable_exclusive_unlock:
            self.logger.warning("OMAP file exclusive unlock was disabled, will not unlock file")
            return

        if unlock_exclusive:
            lock_kind = OmapLock.EXCLUSIVE_LOCK_NAME
        else:
            lock_kind = OmapLock.SHARED_LOCK_NAME

        raise_ex = None
        lock_cookie = self.build_omap_lock_cookie(unlock_exclusive, cookie_suffix)
        with OmapLock.changes_lock:
            try:
                if self.omap_state.ioctx:
                    self.do_unlock_omap(lock_cookie, lock_kind)
                else:
                    self.logger.warning("Trying to unlock OMAP when Rados connection is closed")
            except rados.ObjectNotFound as ex:
                raise_ex = ex

            try:
                OmapLock.locked_by[(threading.get_native_id(), lock_kind)] -= 1
                lock_cnt = OmapLock.locked_by[(threading.get_native_id(), lock_kind)]
                if lock_cnt <= 0:
                    OmapLock.locked_by.pop((threading.get_native_id(), lock_kind), None)
                    if lock_cnt < 0:
                        errmsg = f"Mismatch in lock/unlock, got a negative " \
                                 f"lock count for a {lock_kind} lock in thread " \
                                 f"{threading.get_native_id()}"
                        self.logger.error(errmsg)
                        if raise_ex is None:
                            raise_ex = RuntimeError(errmsg)
            except KeyError:
                pass

            if lock_cookie in OmapLock.lock_cookie:
                OmapLock.lock_cookie.remove(lock_cookie)
            else:
                self.logger.warning(f"OMAP lock cookie {lock_cookie} is missing during "
                                    f"unlock cleanup.")
                self.logger.debug(f"OMAP lock cookie is missing during unlock cleanup, thread id: "
                                  f"{threading.get_native_id()}, "
                                  f"id: {self.omap_state.id_text}, cookie: "
                                  f"{lock_cookie}")
            if unlock_exclusive:
                OmapLock.exclusive_lock_timestamp = 0

            if raise_ex is not None:
                raise raise_ex

    def unlock_all_omap(self):
        with OmapLock.changes_lock:
            cookies = OmapLock.lock_cookie.copy()
        for lock_cookie in cookies:
            assert self.omap_state.ioctx, "Rados connection got closed in the middle of shutdown"
            try:
                self.do_unlock_omap(lock_cookie)
            except Exception:
                pass

        OmapLock.reset_lock_markers()

    def write_locked_by_me(self) -> bool:
        lock_cookie = self.build_omap_lock_cookie(True)
        thread_id = threading.get_native_id()
        with OmapLock.changes_lock:
            if not OmapLock.is_exclusively_locked():
                return False
            if (thread_id, OmapLock.EXCLUSIVE_LOCK_NAME) not in OmapLock.locked_by:
                return False
            return lock_cookie in OmapLock.lock_cookie

    def did_the_exclusive_lock_expire(self) -> bool:
        if not self.omap_file_lock_duration:
            return False
        with OmapLock.changes_lock:
            if not OmapLock.is_exclusively_locked():
                return False
            elapsed = time.monotonic() - OmapLock.exclusive_lock_timestamp
            return elapsed >= self.omap_file_lock_duration

    @classmethod
    def reset_lock_markers(cls):
        with cls.changes_lock:
            cls.exclusive_lock_timestamp = 0
            cls.locked_by = {}
            cls.lock_cookie = []


class OmapReadGuard:
    def __init__(self, omap_lock: OmapLock):
        self.omap_lock = omap_lock
        self.cookie_suffix = None
        self.actually_locked = False
        self.lock_start_time = 0.0

    def __enter__(self):
        try:
            if self.omap_lock.omap_file_lock_duration > 0:
                self.cookie_suffix = time.time_ns()
                self.omap_lock.lock_omap(False, False, self.cookie_suffix)
                self.lock_start_time = time.monotonic()
                self.actually_locked = True
            return self
        except FileExistsError:
            # we can contiune as we already hold a write lock, but we shouldn't try to unlock
            self.actually_locked = False
            return self
        except Exception:
            pass
        return None

    def __exit__(self, typ, value, traceback):
        if self.actually_locked:
            self.omap_lock.unlock_omap(False, self.cookie_suffix)
            duration = 0.0
            if self.lock_start_time:
                duration = time.monotonic() - self.lock_start_time
            self.lock_start_time = 0.0
            assert duration <= self.omap_lock.omap_file_lock_duration, \
                f"Operation ran for {duration:.2f} seconds, but the " \
                f"OMAP {OmapLock.SHARED_LOCK_NAME} lock expired after " \
                f"{self.omap_lock.omap_file_lock_duration} seconds. Consider " \
                f"enlarging the OMAP lock duration field."
        self.cookie_suffix = None
        self.actually_locked = False


class OmapWriteGuard:
    def __init__(self, omap_lock: OmapLock):
        self.omap_lock = omap_lock
        self.lock_start_time = 0.0

    def __enter__(self):
        if self.omap_lock.omap_file_lock_duration > 0:
            self.omap_lock.lock_omap()
            self.lock_start_time = time.monotonic()
        return self

    def __exit__(self, typ, value, traceback):
        if self.omap_lock.omap_file_lock_duration > 0:
            self.omap_lock.unlock_omap()
            duration = 0.0
            if self.lock_start_time:
                duration = time.monotonic() - self.lock_start_time
            self.lock_start_time = 0.0
            assert duration <= self.omap_lock.omap_file_lock_duration, \
                f"Operation ran for {duration:.2f} seconds, but the " \
                f"OMAP {OmapLock.EXCLUSIVE_LOCK_NAME} lock expired after " \
                f"{self.omap_lock.omap_file_lock_duration} seconds. Consider " \
                f"enlarging the OMAP lock duration field."


class OmapGatewayState(GatewayState):
    """Persists gateway NVMeoF target state to an OMAP object.

    Handles reads/writes of persistent NVMeoF target state data in key/value
    format within an OMAP object.

    Class attributes:
        X_KEY: Key name for "X"

    Instance attributes:
        config: Basic gateway parameters
        version: Local gateway NVMeoF target state version
        logger: Logger instance to track OMAP access events
        omap_name: OMAP object name
        ioctx: I/O context which allows OMAP access
        watch: Watcher for the OMAP object
    """

    OMAP_VERSION_KEY = "omap_version"

    class UpdateTrigger():
        """Used for trigerring an update even though there was no real change"""

        value = 0

        @staticmethod
        def increase() -> int:
            OmapGatewayState.UpdateTrigger.value += 1
            return OmapGatewayState.UpdateTrigger.value

    def __init__(self, config, set_gateway_exit_message, id_text=""):
        self.config = config
        self.version = 1
        self.logger = GatewayLogger(self.config).logger
        self.ioctx = None
        self.watch = None
        self.omap_lock = None
        self.update_trigger = OmapGatewayState.UpdateTrigger()
        gateway_group = self.config.get("gateway", "group")
        self.omap_name = f"nvmeof.{gateway_group}.state" if gateway_group else "nvmeof.state"
        self.notify_timeout = self.config.getint_with_default("gateway",
                                                              "state_update_timeout_in_msec",
                                                              2000)
        # This is a development flag, in case we run into issues with gateway crashes in the field
        self.abort_on_error = self.config.getboolean_with_default("gateway",
                                                                  "abort_on_errors",
                                                                  True)
        self.conn = None
        self.id_text = id_text
        self.up_and_running = True
        self.set_gateway_exit_message = set_gateway_exit_message

        try:
            self.ioctx = self.open_rados_connection(self.config)
            # Create a new gateway persistence OMAP object
            with rados.WriteOpCtx() as write_op:
                # Set exclusive parameter to fail write_op if object exists
                write_op.new(rados.LIBRADOS_CREATE_EXCLUSIVE)
                self.ioctx.set_omap(write_op, (self.OMAP_VERSION_KEY,),
                                    (str(self.version),))
                self.ioctx.operate_write_op(write_op, self.omap_name)
                self.logger.info(
                    f"First gateway: created object {self.omap_name}")
        except rados.ObjectExists:
            self.logger.info(f"{self.omap_name} OMAP object already exists.")
        except Exception:
            self.logger.exception("Unable to create OMAP, exiting!")
            raise

    def __exit__(self, exc_type, exc_value, traceback):
        self.cleanup_omap()

    def open_rados_connection(self, config):
        ceph_pool = config.get("ceph", "pool")
        ceph_conf = config.get("ceph", "config_file")
        rados_id = config.get_with_default("ceph", "id", "")
        conn = rados.Rados(conffile=ceph_conf, rados_id=rados_id)
        conn.connect()
        self.conn = conn
        ioctx = conn.open_ioctx(ceph_pool)
        return ioctx

    def get_local_version(self) -> int:
        """Returns local version."""
        return self.version

    def set_local_version(self, version_update: int):
        """Sets local version."""
        self.version = version_update

    def get_omap_version(self) -> int:
        """Returns OMAP version."""
        if not self.ioctx:
            self.logger.warning("Trying to get OMAP version when Rados connection is closed")
            return -1

        with rados.ReadOpCtx() as read_op:
            i, _ = self.ioctx.get_omap_vals_by_keys(read_op,
                                                    (self.OMAP_VERSION_KEY,))
            self.ioctx.operate_read_op(read_op, self.omap_name)
        value_list = list(dict(i).values())
        if len(value_list) == 1:
            val = int(value_list[0])
            return val
        else:
            self.logger.error(
                f"Read of OMAP version key ({self.OMAP_VERSION_KEY}) returns"
                f" invalid number of values ({value_list}).")
            raise

    def read_omap_values(self):
        """Returns dict of all OMAP keys and values."""
        omap_list = [("", 0)]   # Dummy, non empty, list value. Just so we would enter the while
        omap_dict = {}

        # The number of items returned is limited by Ceph, so we need to read in
        # a loop until no more items are returned
        get_omap_vals_count = 0
        while len(omap_list) > 0:
            last_key_read = omap_list[-1][0]
            with rados.ReadOpCtx() as read_op:
                if not self.ioctx:
                    raise RuntimeError("Trying to get OMAP state when Rados "
                                       "connection is closed")
                i, _ = self.ioctx.get_omap_vals(read_op, last_key_read, "", -1)
                self.ioctx.operate_read_op(read_op, self.omap_name)
                omap_list = list(i)
                omap_dict.update(dict(omap_list))
                get_omap_vals_count += 1

        return omap_dict, get_omap_vals_count

    def get_state_internal(self) -> Dict[str, str]:
        """Returns dict of all OMAP keys and values."""

        got_omap_lock = False
        get_omap_vals_count = 0
        omap_dict = None
        if self.omap_lock and self.omap_lock.omap_file_lock_on_read:
            try:
                actually_locked = False
                with OmapReadGuard(self.omap_lock) as guard:
                    if guard is None:
                        self.logger.error(f"Failed to lock OMAP file for read, will try "
                                          f"to read atomically without a lock ({self.id_text})")
                    else:
                        got_omap_lock = True
                        if guard.actually_locked:
                            actually_locked = True
                            self.logger.debug(f"Locked OMAP file before reading its "
                                              f"content ({self.id_text})")
                        else:
                            self.logger.debug(f"OMAP file is already locked, read its "
                                              f"content ({self.id_text})")
                        omap_dict, get_omap_vals_count = self.read_omap_values()
                if actually_locked:
                    self.logger.debug(f"Released OMAP file lock after reading "
                                      f"content ({self.id_text})")
                if omap_dict is not None:
                    assert got_omap_lock
                    return omap_dict
            except Exception:
                self.logger.exception(f"Failed to lock OMAP file ({self.id_text})")
                # We passed the lock, so we got an exception trying to read
                if got_omap_lock:
                    raise

        assert omap_dict is None
        assert not got_omap_lock
        omap_dict, get_omap_vals_count = self.read_omap_values()

        if get_omap_vals_count > 2:
            # We couldn't lock and read OMAP in several calls, which is not atomic
            raise RuntimeError("We failed locking the OMAP file and we can't read it atomically")

        return omap_dict

    def get_state(self, allow_abort_on_error=True) -> Dict[str, str]:
        """Returns dict of all OMAP keys and values."""

        if not self.up_and_running:
            return None

        try:
            return self.get_state_internal()
        except Exception:
            self.logger.exception(f"Failure while getting state ({self.id_text})")
            if self.up_and_running:
                if self.abort_on_error and allow_abort_on_error:
                    msg = f"Will abort because of an error getting state ({self.id_text})"
                    self.logger.critical(msg)
                    self.up_and_running = False
                    if self.set_gateway_exit_message is not None:
                        if not self.set_gateway_exit_message(msg):
                            self.logger.warning(f"Can't get an indication about the gateway "
                                                f"aborting. Will continue after an error "
                                                f"getting state ({self.id_text})")
                            raise
                    else:
                        self.logger.warning(f"No gateway exit function set, will continue after "
                                            f"an error getting state ({self.id_text})")
                        raise
                else:
                    self.logger.warning(f"Abort on errors is disabled, will continue after "
                                        f"an error getting state ({self.id_text})")
                    raise
            else:
                self.logger.info("Gateway is going down, will ignore this error")
        return None

    def _add_key(self, key: str, val: str):
        """Adds key and value to the OMAP."""
        if not self.ioctx:
            raise RuntimeError("Can't add key when Rados is closed")

        try:
            version_update = self.version + 1
            with rados.WriteOpCtx() as write_op:
                # Compare operation failure will cause write failure
                write_op.omap_cmp(self.OMAP_VERSION_KEY, str(self.version),
                                  rados.LIBRADOS_CMPXATTR_OP_EQ)
                self.ioctx.set_omap(write_op, (key,), (val,))
                self.ioctx.set_omap(write_op, (self.OMAP_VERSION_KEY,),
                                    (str(version_update),))
                self.ioctx.operate_write_op(write_op, self.omap_name)
            self.version = version_update
            self.logger.info(f"omap_key generated: {key}, OMAP version: {version_update}")
        except Exception:
            self.logger.exception("Unable to add key to OMAP, exiting!")
            raise

        # Notify other gateways within the group of change
        try:
            self.ioctx.notify(self.omap_name, timeout_ms=self.notify_timeout)
        except Exception:
            self.logger.warning("Failed to notify.")

    def _remove_key(self, key: str):
        """Removes key from the OMAP."""
        if not self.ioctx:
            raise RuntimeError("Can't remove key when Rados is closed")

        try:
            version_update = self.version + 1
            with rados.WriteOpCtx() as write_op:
                # Compare operation failure will cause remove failure
                write_op.omap_cmp(self.OMAP_VERSION_KEY, str(self.version),
                                  rados.LIBRADOS_CMPXATTR_OP_EQ)
                self.ioctx.remove_omap_keys(write_op, (key,))
                self.ioctx.set_omap(write_op, (self.OMAP_VERSION_KEY,),
                                    (str(version_update),))
                self.ioctx.operate_write_op(write_op, self.omap_name)
            self.version = version_update
            self.logger.debug(f"omap_key removed: {key}")
        except Exception:
            self.logger.exception("Unable to remove key from OMAP, exiting!")
            raise

        # Notify other gateways within the group of change
        try:
            self.ioctx.notify(self.omap_name, timeout_ms=self.notify_timeout)
        except Exception:
            self.logger.warning("Failed to notify.")

    def trigger_update(self):
        """Trigger an update even if nothing has changed"""

        val = self.update_trigger.increase()
        self._add_key(GatewayState.UPDATE_TRIGGER_PREFIX, f"value: {val}")

    def delete_state(self):
        """Deletes OMAP object contents."""
        if not self.ioctx:
            raise RuntimeError("Can't delete state when Rados is closed")

        try:
            # Clear the object and re-add the version key in a single atomic
            # write operation. Committing the clear on its own would leave the
            # object momentarily empty, and a peer gateway's update thread
            # reading it in that window would see no version key.
            with rados.WriteOpCtx() as write_op:
                self.ioctx.clear_omap(write_op)
                self.ioctx.set_omap(write_op, (self.OMAP_VERSION_KEY,),
                                    (str(1),))
                self.ioctx.operate_write_op(write_op, self.omap_name)
                self.logger.info("Deleted OMAP contents.")
        except Exception:
            self.logger.exception("Error deleting OMAP contents, exiting!")
            raise

    def register_watch(self, notify_event):
        """Sets a watch on the OMAP object for changes."""

        def _watcher_callback(notify_id, notifier_id, watch_id, data):
            notify_event.set()

        if not self.ioctx:
            return

        if self.watch is None:
            try:
                self.watch = self.ioctx.watch(self.omap_name, _watcher_callback)
            except Exception:
                self.logger.exception("Unable to initiate watch")
        else:
            self.logger.info("Watch already exists.")

    def cleanup_omap(self, omap_lock=None):
        self.logger.info(f"Cleanup OMAP on exit ({self.id_text})")
        if self.watch:
            try:
                self.watch.close()
                self.logger.debug(f"Unregistered watch ({self.id_text})")
                self.watch = None
            except Exception:
                pass
        if omap_lock and omap_lock.omap_file_lock_duration > 0:
            try:
                # We already shutting down, no point in raising exceptions now
                omap_lock.omap_file_ignore_unlock_errors = True
                omap_lock.unlock_all_omap()
                self.logger.debug(f"Unlocked all OMAP locks ({self.id_text})")
            except Exception:
                pass
        if self.ioctx:
            try:
                self.ioctx.close()
                self.logger.debug(f"Closed Rados connection ({self.id_text})")
                self.ioctx = None
            except Exception:
                pass
        if self.conn:
            self.conn.shutdown()
            self.conn = None


class GatewayStateHandler:
    """Maintains consistency in NVMeoF target state store instances.

    Instance attributes:
        config: Basic gateway parameters
        logger: Logger instance to track events
        local: Local GatewayState instance
        gateway_rpc_caller: Callback to GatewayServer.gateway_rpc_caller
        omap: OMAP GatewayState instance
        update_interval: Interval to periodically poll for updates
        update_timer: Timer to check for gateway state updates
        use_notify: Flag to indicate use of OMAP watch/notify
    """

    def __init__(self, config, local, omap, gateway_rpc_caller, crypto, id_text=""):
        self.config = config
        self.crypto = crypto
        self.local = local
        self.omap = omap
        self.gateway_rpc_caller = gateway_rpc_caller
        self.update_timer = None
        self.logger = GatewayLogger(self.config).logger
        self.update_interval = self.config.getint("gateway",
                                                  "state_update_interval_sec")
        if self.update_interval < 1:
            self.logger.info("Invalid state_update_interval_sec. Setting to 1.")
            self.update_interval = 1
        self.use_notify = self.config.getboolean("gateway",
                                                 "state_update_notify")
        self.break_update_interval = self.config.getint_with_default("gateway",
                                                                     "break_update_interval_sec",
                                                                     25)
        self.update_is_active_lock = threading.Lock()
        self.first_update_over = False
        self.first_update_over_time = 0
        self.id_text = id_text
        self.up_and_running = True

    def is_initialization_over(self) -> bool:
        return self.first_update_over

    def get_initialization_over_info(self) -> tuple[bool, float]:
        return (self.first_update_over, self.first_update_over_time)

    def add_namespace(self, subsystem_nqn: str, nsid: str, val: str):
        """Adds a namespace to the state data store."""
        self.omap.add_namespace(subsystem_nqn, nsid, val)
        self.local.add_namespace(subsystem_nqn, nsid, val)

    def remove_namespace(self, subsystem_nqn: str, nsid: str):
        """Removes a namespace from the state data store."""
        self.omap.remove_namespace(subsystem_nqn, nsid)
        self.local.remove_namespace(subsystem_nqn, nsid)

    def add_namespace_qos(self, subsystem_nqn: str, nsid: str, val: str):
        """Adds namespace's QOS settings to the state data store."""
        self.omap.add_namespace_qos(subsystem_nqn, nsid, val)
        self.local.add_namespace_qos(subsystem_nqn, nsid, val)

    def remove_namespace_qos(self, subsystem_nqn: str, nsid: str):
        """Removes namespace's QOS settings from the state data store."""
        self.omap.remove_namespace_qos(subsystem_nqn, nsid)
        self.local.remove_namespace_qos(subsystem_nqn, nsid)

    def add_namespace_refresh_size(self, subsystem_nqn: str, nsid: str):
        """Adds namespace's refresh size request to the state data store."""
        self.omap.add_namespace_refresh_size(subsystem_nqn, nsid)
        self.local.add_namespace_refresh_size(subsystem_nqn, nsid)

    def remove_namespace_refresh_size(self, subsystem_nqn: str, nsid: str):
        """Removes namespace's refresh size request from the state data store."""
        self.omap.remove_namespace_refresh_size(subsystem_nqn, nsid)
        self.local.remove_namespace_refresh_size(subsystem_nqn, nsid)

    def add_namespace_host(self, subsystem_nqn: str, nsid: str, host: str, val: str):
        """Adds namespace's host to the state data store."""
        self.omap.add_namespace_host(subsystem_nqn, nsid, host, val)
        self.local.add_namespace_host(subsystem_nqn, nsid, host, val)

    def remove_namespace_host(self, subsystem_nqn: str, nsid: str, host: str):
        """Removes namespace's host from the state data store."""
        self.omap.remove_namespace_host(subsystem_nqn, nsid, host)
        self.local.remove_namespace_host(subsystem_nqn, nsid, host)

    def add_subsystem(self, subsystem_nqn: str, val: str):
        """Adds a subsystem to the state data store."""
        self.omap.add_subsystem(subsystem_nqn, val)
        self.local.add_subsystem(subsystem_nqn, val)

    def remove_subsystem(self, subsystem_nqn: str):
        """Removes a subsystem from the state data store."""
        self.omap.remove_subsystem(subsystem_nqn)
        self.local.remove_subsystem(subsystem_nqn)

    def add_host(self, subsystem_nqn: str, host_nqn: str, val: str):
        """Adds a host to the state data store."""
        self.omap.add_host(subsystem_nqn, host_nqn, val)
        self.local.add_host(subsystem_nqn, host_nqn, val)

    def remove_host(self, subsystem_nqn: str, host_nqn: str):
        """Removes a host from the state data store."""
        self.omap.remove_host(subsystem_nqn, host_nqn)
        self.local.remove_host(subsystem_nqn, host_nqn)

    def add_connected_host(self, subsystem_nqn: str, host_nqn: str, salt: str, val: str):
        """Adds a connected host indication to the state data store."""
        self.omap.add_connected_host(subsystem_nqn, host_nqn, salt, val)
        self.local.add_connected_host(subsystem_nqn, host_nqn, salt, val)

    def remove_connected_host(self, subsystem_nqn: str, host_nqn: str):
        """Removes a connected host indication from the state data store."""
        self.omap.remove_connected_host(subsystem_nqn, host_nqn)
        self.local.remove_connected_host(subsystem_nqn, host_nqn)

    def add_kmip_server_endpoint(self,
                                 subsystem_nqn: str,
                                 name: str,
                                 address: str,
                                 port: int,
                                 val: str):
        """Adds a KMIP server endpoint to the state data store."""
        self.omap.add_kmip_server_endpoint(subsystem_nqn, name, address, port, val)
        self.local.add_kmip_server_endpoint(subsystem_nqn, name, address, port, val)

    def remove_kmip_server_endpoint(self, subsystem_nqn: str, name: str, address: str, port: int):
        """Removes a KMIP server endpoint from the state data store."""
        self.omap.remove_kmip_server_endpoint(subsystem_nqn, name, address, port)
        self.local.remove_kmip_server_endpoint(subsystem_nqn, name, address, port)

    def add_listener(self, subsystem_nqn: str, gateway: str, trtype: str, traddr: str,
                     trsvcid: str, val: str):
        """Adds a listener to the state data store."""
        self.omap.add_listener(subsystem_nqn, gateway, trtype, traddr, trsvcid, val)
        self.local.add_listener(subsystem_nqn, gateway, trtype, traddr, trsvcid, val)

    def remove_listener(self, subsystem_nqn: str, gateway: str, trtype: str,
                        traddr: str, trsvcid: str):
        """Removes a listener from the state data store."""
        self.omap.remove_listener(subsystem_nqn, gateway, trtype, traddr,
                                  trsvcid)
        self.local.remove_listener(subsystem_nqn, gateway, trtype, traddr,
                                   trsvcid)

    def delete_state(self):
        """Deletes state data stores."""
        self.omap.delete_state()
        self.local.delete_state()

    def start_update(self):
        """Initiates periodic polling and watch/notify for updates."""
        notify_event = threading.Event()
        if self.use_notify:
            # Register a watch on OMAP state
            self.omap.register_watch(notify_event)

        # Start polling for state updates
        if self.update_timer is None:
            self.update_timer = threading.Thread(target=self._update_caller,
                                                 daemon=True,
                                                 args=(notify_event,))
            self.update_timer.start()
        else:
            self.logger.info("Update timer already set.")

    def _update_caller(self, notify_event):
        """Periodically calls for update."""
        while True:
            if not self.up_and_running:
                self.logger.warning("Server is going down, stop updates")
                break
            update_time = time.time() + self.update_interval
            self.update()
            notify_event.wait(max(update_time - time.time(), 0))
            notify_event.clear()

    def _normalize_json_string(val: str) -> str:
        return val if val else ""

    def _normalize_json_boolean(val: bool) -> bool:
        return val if val else False

    def _normalize_json_int(val):
        return val if val else 0

    def _parse_namespace_req(self, val):
        req = None
        try:
            req = json_format.Parse(val,
                                    pb2.namespace_add_req(),
                                    ignore_unknown_fields=True)
        except json_format.ParseError:
            self.logger.exception(f"Got exception parsing {val}")

        if req is None:
            return req

        # Because of Json formatting of empty fields we might get a difference here,
        # so just use the same values for empty
        req.rbd_pool_name = GatewayStateHandler._normalize_json_string(req.rbd_pool_name)
        req.rbd_image_name = GatewayStateHandler._normalize_json_string(req.rbd_image_name)
        req.rados_namespace_name = GatewayStateHandler._normalize_json_string(
            req.rados_namespace_name)
        req.subsystem_nqn = GatewayStateHandler._normalize_json_string(req.subsystem_nqn)
        req.uuid = GatewayStateHandler._normalize_json_string(req.uuid)
        req.rbd_data_pool_name = GatewayStateHandler._normalize_json_string(req.rbd_data_pool_name)
        req.location = GatewayStateHandler._normalize_json_string(req.location)
        req.create_image = GatewayStateHandler._normalize_json_boolean(req.create_image)
        req.force = GatewayStateHandler._normalize_json_boolean(req.force)
        req.no_auto_visible = GatewayStateHandler._normalize_json_boolean(req.no_auto_visible)
        req.trash_image = GatewayStateHandler._normalize_json_boolean(req.trash_image)
        req.disable_auto_resize = \
            GatewayStateHandler._normalize_json_boolean(req.disable_auto_resize)
        req.read_only = GatewayStateHandler._normalize_json_boolean(req.read_only)
        req.nsid = GatewayStateHandler._normalize_json_int(req.nsid)
        req.block_size = GatewayStateHandler._normalize_json_int(req.block_size)
        req.anagrpid = GatewayStateHandler._normalize_json_int(req.anagrpid)
        req.size = GatewayStateHandler._normalize_json_int(req.size)

        return req

    def namespace_need_to_be_re_added(self, old_req, new_req) -> bool:
        # Ignore the changes we can deal with directly and see if there
        # are more changes

        old = copy.copy(old_req)
        old.anagrpid = new_req.anagrpid
        old.no_auto_visible = new_req.no_auto_visible
        old.trash_image = new_req.trash_image
        old.location = new_req.location
        old.disable_auto_resize = new_req.disable_auto_resize
        return old != new_req

    def namespace_lb_group_id_changed(self, old_req, new_req):
        # If the lb group id field has changed we should use change_lb_group
        # request instead of re-adding the namespace

        assert old_req != new_req, f"Something was wrong we shouldn't get identical " \
                                   f"old and new values ({old_req})"
        if old_req.anagrpid == new_req.anagrpid:
            return None

        return new_req.anagrpid

    def namespace_visibility_changed(self, old_req, new_req):
        # If the visibility field has changed we can use change_visibility
        # request instead of re-adding the namespace

        assert old_req != new_req, f"Something was wrong we shouldn't get identical " \
                                   f"old and new values ({old_req})"
        if old_req.no_auto_visible == new_req.no_auto_visible:
            return None

        return not new_req.no_auto_visible

    def namespace_location_changed(self, old_req, new_req):
        # If the location field has changed we can use change_location
        # request instead of re-adding the namespace

        assert old_req != new_req, f"Something was wrong we shouldn't get identical " \
                                   f"old and new values ({old_req})"
        if old_req.location == new_req.location:
            return (False, None)

        return (True, new_req.location)

    def namespace_trash_image_changed(self, old_req, new_req):
        # If the RBD trash image flag has changed we can use set_rbd_trash_image
        # request instead of re-adding the namespace

        assert old_req != new_req, f"Something was wrong we shouldn't get identical " \
                                   f"old and new values ({old_req})"
        if old_req.trash_image == new_req.trash_image:
            return None

        return new_req.trash_image

    def namespace_auto_resize_changed(self, old_req, new_req):
        # If the auto resize disabled flag has changed we can use set_auto_resize
        # request instead of re-adding the namespace

        assert old_req != new_req, f"Something was wrong we shouldn't get identical " \
                                   f"old and new values ({old_req})"
        if old_req.disable_auto_resize == new_req.disable_auto_resize:
            return None

        return new_req.disable_auto_resize

    def host_only_key_changed(self, old_val, new_val):
        # If only the dhchap key has changed we can use change_key request
        # instead of re-adding the host
        old_req = None
        new_req = None
        try:
            old_req = json_format.Parse(old_val, pb2.add_host_req(), ignore_unknown_fields=True)
        except json_format.ParseError:
            self.logger.exception(f"Got exception parsing {old_val}")
            return (False, None, False)
        try:
            new_req = json_format.Parse(new_val, pb2.add_host_req(), ignore_unknown_fields=True)
        except json_format.ParseError:
            self.logger.exeption(f"Got exception parsing {new_val}")
            return (False, None, False)
        if not old_req or not new_req:
            self.logger.debug(f"Failed to parse requests, old: {old_val} -> "
                              f"{old_req}, new: {new_val} -> {new_req}")
            return (False, None, False)
        assert old_req != new_req, f"Something was wrong we shouldn't get identical " \
                                   f"old and new values ({old_req})"
        # Because of Json formatting of empty fields we might get a difference here,
        # so just use the same values for empty
        old_req.dhchap_key = GatewayStateHandler._normalize_json_string(old_req.dhchap_key)
        new_req.dhchap_key = GatewayStateHandler._normalize_json_string(new_req.dhchap_key)
        old_req.dhchap_ctrlr_key = GatewayStateHandler._normalize_json_string(
            old_req.dhchap_ctrlr_key)
        new_req.dhchap_ctrlr_key = GatewayStateHandler._normalize_json_string(
            new_req.dhchap_ctrlr_key)
        old_req.key_encrypted = GatewayStateHandler._normalize_json_boolean(old_req.key_encrypted)
        new_req.key_encrypted = GatewayStateHandler._normalize_json_boolean(new_req.key_encrypted)
        old_req.ctrlr_key_encrypted = GatewayStateHandler._normalize_json_boolean(
            old_req.ctrlr_key_encrypted)
        new_req.ctrlr_key_encrypted = GatewayStateHandler._normalize_json_boolean(
            new_req.ctrlr_key_encrypted)
        old_req.psk = GatewayStateHandler._normalize_json_string(old_req.psk)
        new_req.psk = GatewayStateHandler._normalize_json_string(new_req.psk)
        old_req.psk_encrypted = GatewayStateHandler._normalize_json_boolean(old_req.psk_encrypted)
        new_req.psk_encrypted = GatewayStateHandler._normalize_json_boolean(new_req.psk_encrypted)
        dhchap_key_changed = old_req.dhchap_key != new_req.dhchap_key
        old_req.dhchap_key = new_req.dhchap_key
        old_req.key_encrypted = new_req.key_encrypted
        dhchap_ctrlr_key_changed = old_req.dhchap_ctrlr_key != new_req.dhchap_ctrlr_key
        old_req.dhchap_ctrlr_key = new_req.dhchap_ctrlr_key
        old_req.ctrlr_key_encrypted = new_req.ctrlr_key_encrypted
        if old_req != new_req:
            # Something besides the keys is different
            return (False, None, False, None, False)
        if dhchap_key_changed:
            new_dhchap_key = new_req.dhchap_key
            new_key_encrypted = new_req.key_encrypted
        else:
            new_dhchap_key = GatewayUtilsCrypto.EXISTING_DHCHAP_KEY
            new_key_encrypted = False
        if dhchap_ctrlr_key_changed:
            new_dhchap_ctrlr_key = new_req.dhchap_ctrlr_key
            new_ctrlr_key_encrypted = new_req.ctrlr_key_encrypted
        else:
            new_dhchap_ctrlr_key = GatewayUtilsCrypto.EXISTING_DHCHAP_KEY
            new_ctrlr_key_encrypted = False
        return (True, new_dhchap_key, new_key_encrypted,
                new_dhchap_ctrlr_key, new_ctrlr_key_encrypted)

    def _parse_subsystem_req(self, val):
        req = None
        try:
            req = json_format.Parse(val,
                                    pb2.create_subsystem_req(),
                                    ignore_unknown_fields=True)
        except json_format.ParseError:
            self.logger.exception(f"Got exception parsing {val}")
        return req

    def subsystem_only_key_changed(self, old_val, new_val):
        # If only the dhchap key field has changed we can use change_key
        # request instead of re-adding the subsystem
        old_req = None
        new_req = None
        try:
            old_req = json_format.Parse(old_val,
                                        pb2.create_subsystem_req(),
                                        ignore_unknown_fields=True)
        except json_format.ParseError:
            self.logger.exception(f"Got exception parsing {old_val}")
            return (False, None, False)
        try:
            new_req = json_format.Parse(new_val,
                                        pb2.create_subsystem_req(),
                                        ignore_unknown_fields=True)
        except json_format.ParseError:
            self.logger.exeption(f"Got exception parsing {new_val}")
            return (False, None, False)
        if not old_req or not new_req:
            self.logger.debug(f"Failed to parse requests, old: {old_val} -> {old_req}, "
                              f"new: {new_val} -> {new_req}")
            return (False, None, False)
        assert old_req != new_req, f"Something was wrong we shouldn't get identical old " \
                                   f"and new values ({old_req})"
        # Because of Json formatting of empty fields we might get a difference here,
        # so just use the same values for empty
        old_req.dhchap_key = GatewayStateHandler._normalize_json_string(old_req.dhchap_key)
        new_req.dhchap_key = GatewayStateHandler._normalize_json_string(new_req.dhchap_key)
        old_req.key_encrypted = GatewayStateHandler._normalize_json_boolean(old_req.key_encrypted)
        new_req.key_encrypted = GatewayStateHandler._normalize_json_boolean(new_req.key_encrypted)
        old_req.dhchap_key = new_req.dhchap_key
        old_req.key_encrypted = new_req.key_encrypted
        if old_req != new_req:
            # Something besides the keys is different
            return (False, None, False)
        return (True, new_req.dhchap_key, new_req.key_encrypted)

    def subsystem_only_use_group_config_network_mask_changed(self, old_val, new_val):
        # If only the use_group_config_network_masks field has changed we can use
        # set_subsystem_use_group_config_network_masks request instead of re-adding
        # the subsystem
        old_req = None
        new_req = None
        try:
            old_req = json_format.Parse(old_val,
                                        pb2.create_subsystem_req(),
                                        ignore_unknown_fields=True)
        except json_format.ParseError:
            self.logger.exception(f"Got exception parsing {old_val}")
            return (False, None)
        try:
            new_req = json_format.Parse(new_val,
                                        pb2.create_subsystem_req(),
                                        ignore_unknown_fields=True)
        except json_format.ParseError:
            self.logger.exception(f"Got exception parsing {new_val}")
            return (False, None)
        if not old_req or not new_req:
            self.logger.debug(f"Failed to parse requests, old: {old_val} -> {old_req}, "
                              f"new: {new_val} -> {new_req}")
            return (False, None)
        assert old_req != new_req, f"Something was wrong we shouldn't get identical old " \
                                   f"and new values ({old_req})"
        old_req.use_group_config_network_masks = new_req.use_group_config_network_masks
        if old_req != new_req:
            # Something besides the flag is different
            return (False, None)
        return (True, new_req.use_group_config_network_masks)

    def subsystem_only_network_mask_changed(self, old_val, new_val):
        # If only the network_mask key field has changed we can use
        # add/del_subsystem_network request instead of re-adding the subsystem
        old_req = None
        new_req = None
        try:
            old_req = json_format.Parse(old_val,
                                        pb2.create_subsystem_req(),
                                        ignore_unknown_fields=True)
        except json_format.ParseError:
            self.logger.exception(f"Got exception parsing {old_val}")
            return (False, None, None)
        try:
            new_req = json_format.Parse(new_val,
                                        pb2.create_subsystem_req(),
                                        ignore_unknown_fields=True)
        except json_format.ParseError:
            self.logger.exeption(f"Got exception parsing {new_val}")
            return (False, None, None)
        if not old_req or not new_req:
            self.logger.debug(f"Failed to parse requests, old: {old_val} -> {old_req}, "
                              f"new: {new_val} -> {new_req}")
            return (False, None, None)
        assert old_req != new_req, f"Something was wrong we shouldn't get identical old " \
                                   f"and new values ({old_req})"

        add = list(set(new_req.network_mask) - set(old_req.network_mask))
        delete = list(set(old_req.network_mask) - set(new_req.network_mask))
        old_req.network_mask[:] = new_req.network_mask
        if old_req != new_req:
            # Something besides the network_mask is different
            return (False, None, None)
        return (True, add, delete)

    def subsystem_several_changes_steps(self, subsys_nqn, old_val, new_val):
        # If several of the fields we can change without re-adding the subsystem have
        # changed together, split the change into the same requests we use when only one
        # of them changes. The requests are returned in the order they should be applied,
        # each with the subsystem entry as it is once it is applied, as the requests
        # validate against the local subsystem entry
        old_req = self._parse_subsystem_req(old_val)
        new_req = self._parse_subsystem_req(new_val)
        entry = self._parse_subsystem_req(old_val)
        if old_req is None or new_req is None or entry is None:
            return None

        for req in [old_req, new_req]:
            req.dhchap_key = GatewayStateHandler._normalize_json_string(req.dhchap_key)
            req.key_encrypted = GatewayStateHandler._normalize_json_boolean(req.key_encrypted)
            req.use_group_config_network_masks = GatewayStateHandler._normalize_json_boolean(
                req.use_group_config_network_masks)
        other_fields = copy.copy(old_req)
        other_fields.dhchap_key = new_req.dhchap_key
        other_fields.key_encrypted = new_req.key_encrypted
        other_fields.network_mask[:] = new_req.network_mask
        other_fields.use_group_config_network_masks = new_req.use_group_config_network_masks
        if other_fields != new_req:
            # Something else is different, the subsystem has to be re-added
            return None

        key_changed = old_req.dhchap_key != new_req.dhchap_key or \
            old_req.key_encrypted != new_req.key_encrypted
        add = [net for net in new_req.network_mask if net not in old_req.network_mask]
        delete = [net for net in old_req.network_mask if net not in new_req.network_mask]
        disable_group_conf = old_req.use_group_config_network_masks and \
            not new_req.use_group_config_network_masks
        enable_group_conf = new_req.use_group_config_network_masks and \
            not old_req.use_group_config_network_masks
        if not key_changed and not add and not delete and \
           not disable_group_conf and not enable_group_conf:
            return None

        def step(state_key, req, is_add_req):
            return (state_key,
                    json_format.MessageToJson(req, preserving_proto_field_name=True,
                                              including_default_value_fields=True),
                    is_add_req,
                    json_format.MessageToJson(entry, preserving_proto_field_name=True,
                                              including_default_value_fields=True))

        group_conf_key = GatewayState.build_subsystem_use_group_config_network_masks_key(
            subsys_nqn)
        # Group config network masks should be disabled before adding a network mask and
        # all network masks should be deleted before enabling them
        before_removals = []
        if disable_group_conf:
            entry.use_group_config_network_masks = False
            req = pb2.set_subsystem_use_group_config_network_masks_req(
                subsystem_nqn=subsys_nqn, use_group_config_network_masks=False)
            before_removals.append(step(group_conf_key, req, True))
        # Like with network mask only changes, these are sent with the removals
        for net in add:
            entry.network_mask.append(net)
            req = pb2.add_subsystem_network_req(subsystem_nqn=subsys_nqn, network_mask=net)
            before_removals.append(step(GatewayState.build_subsystem_network_add_key(
                subsys_nqn, net), req, False))
        for net in delete:
            entry.network_mask.remove(net)
            req = pb2.del_subsystem_network_req(subsystem_nqn=subsys_nqn, network_mask=net)
            before_removals.append(step(GatewayState.build_subsystem_network_del_key(
                subsys_nqn, net), req, False))
        after_additions = []
        if enable_group_conf:
            entry.use_group_config_network_masks = True
            req = pb2.set_subsystem_use_group_config_network_masks_req(
                subsystem_nqn=subsys_nqn, use_group_config_network_masks=True)
            after_additions.append(step(group_conf_key, req, True))

        return (key_changed, new_req.dhchap_key, new_req.key_encrypted,
                before_removals, after_additions)

    def break_namespace_attribute_key(self, prefix: str, ns_key: str):
        if not ns_key.startswith(prefix):
            self.logger.warning(f"Invalid namespace attribute key \"{ns_key}\", "
                                f"can't find key parts")
            return (None, None)
        key_end = ns_key[len(prefix):]
        key_parts = key_end.split(GatewayState.OMAP_KEY_DELIMITER)
        if len(key_parts) != 2:
            self.logger.warning(f"Invalid namespace attribute key \"{ns_key}\", "
                                f"can't find key parts")
            return (None, None)
        if not GatewayUtils.is_valid_nqn(key_parts[0]):
            self.logger.warning(f"Invalid NQN \"{key_parts[0]}\" found for namespace "
                                f"attribute key \"{ns_key}\", can't find key parts")
            return (None, None)
        nqn = key_parts[0]
        try:
            nsid = int(key_parts[1])
        except ValueError:
            self.logger.exception(f"Invalid NSID \"{key_parts[1]}\" found for namespace "
                                  f"attribute key \"{ns_key}\", can't find key parts")
            return (None, None)

        return (nqn, nsid)

    def break_namespace_key(self, ns_key: str):
        return self.break_namespace_attribute_key(GatewayState.NAMESPACE_PREFIX, ns_key)

    def break_namespace_refresh_size_key(self, ns_key: str):
        return self.break_namespace_attribute_key(GatewayState.NAMESPACE_REFRESH_SIZE_PREFIX,
                                                  ns_key)

    def break_host_key(self, host_key: str):
        if not host_key.startswith(GatewayState.HOST_PREFIX):
            self.logger.warning(f"Invalid host key \"{host_key}\", can't find key parts")
            return (None, None)
        key_end = host_key[len(GatewayState.HOST_PREFIX):]
        key_parts = key_end.split(GatewayState.OMAP_KEY_DELIMITER)
        if len(key_parts) != 2:
            self.logger.warning(f"Invalid host key \"{host_key}\", can't find key parts")
            return (None, None)
        if not GatewayUtils.is_valid_nqn(key_parts[0]):
            self.logger.warning(f"Invalid subsystem NQN \"{key_parts[0]}\" found for host key "
                                f"\"{host_key}\", can't find key parts")
            return (None, None)
        subsys_nqn = key_parts[0]
        if key_parts[1] != "*" and not GatewayUtils.is_valid_nqn(key_parts[1]):
            self.logger.warning(f"Invalid host NQN \"{key_parts[0]}\" found for host key "
                                f"\"{host_key}\", can't find key parts")
            return (None, None)
        host_nqn = key_parts[1]

        return (subsys_nqn, host_nqn)

    def break_subsystem_key(self, subsys_key: str):
        if not subsys_key.startswith(GatewayState.SUBSYSTEM_PREFIX):
            self.logger.warning(f"Invalid subsystem key \"{subsys_key}\", can't find key")
            return None
        key_parts = subsys_key.split(GatewayState.OMAP_KEY_DELIMITER)
        if len(key_parts) != 2:
            self.logger.warning(f"Invalid subsystem key \"{subsys_key}\", can't find key")
            return None
        if not GatewayUtils.is_valid_nqn(key_parts[1]):
            self.logger.warning(f"Invalid subsystem NQN \"{key_parts[0]}\" found for subsystem "
                                f"key \"{subsys_key}\", can't find key")
            return None
        subsys_nqn = key_parts[1]

        return subsys_nqn

    def get_str_from_bytes(val):
        val_str = val.decode() if isinstance(val, bytes) else val
        return val_str

    def compare_state_values(val1, val2) -> bool:
        # We sometimes get one value as type bytes and the other as type str,
        # so convert them both to str for the comparison
        val1_str = GatewayStateHandler.get_str_from_bytes(val1)
        val2_str = GatewayStateHandler.get_str_from_bytes(val2)
        return val1_str == val2_str

    def update(self) -> bool:
        """Checks for updated OMAP state and initiates local update."""

        if self.update_is_active_lock.locked():
            self.logger.warning("An update is already running, ignore")
            return False

        with self.update_is_active_lock:
            prefix_list = [
                GatewayState.SUBSYSTEM_PREFIX,
                GatewayState.HOST_PREFIX,
                GatewayState.CONNECTED_HOST_PREFIX,
                GatewayState.KMIP_SERVER_ENDPOINT_PREFIX,
                GatewayState.NAMESPACE_PREFIX,
                GatewayState.NAMESPACE_QOS_PREFIX,
                GatewayState.NAMESPACE_VISIBILITY_OFF_PREFIX,
                GatewayState.NAMESPACE_HOST_PREFIX,
                GatewayState.NAMESPACE_VISIBILITY_ON_PREFIX,
                GatewayState.NAMESPACE_REFRESH_SIZE_PREFIX,
                GatewayState.LISTENER_PREFIX,
                GatewayState.SUBSYSTEM_NETWORK_MASK,
                GatewayState.SUBSYSTEM_NETWORK_DEL_PREFIX,
                GatewayState.SUBSYSTEM_NETWORK_ADD_PREFIX,
                GatewayState.UPDATE_TRIGGER_PREFIX,
            ]

            if not self.omap.ioctx:
                self.logger.warning("Can't update when Rados connection is closed")
                return False

            # Get version and state from OMAP
            try:
                omap_state_dict = self.omap.get_state(False)
                if omap_state_dict is None:
                    return False
                omap_version = int(omap_state_dict[self.omap.OMAP_VERSION_KEY])
                local_version = self.omap.get_local_version()
            except RuntimeError:
                self.logger.exception("Failure getting OMAP state")
                return False
            except Exception:
                if not self.omap.ioctx:
                    self.logger.warning("Can't update when Rados connection is closed")
                    return False
                raise

            self.logger.debug(f"Check local version {local_version} against OMAP version "
                              f"{omap_version} ({self.id_text}).")
            if local_version < omap_version:
                self.logger.info(f"Start update from {local_version} to {omap_version} "
                                 f"({self.id_text}).")
                local_state_dict = self.local.get_state()
                local_state_keys = local_state_dict.keys()
                omap_state_keys = omap_state_dict.keys()

                # Find OMAP additions
                added_keys = omap_state_keys - local_state_keys
                self.logger.debug(f"Added keys: {added_keys}")
                added = {key: omap_state_dict[key] for key in added_keys}
                grouped_added = self._group_by_prefix(added, prefix_list)
                # Find OMAP changes
                same_keys = omap_state_keys & local_state_keys
                changed = {
                    key: omap_state_dict[key]
                    for key in same_keys
                    if not GatewayStateHandler.compare_state_values(local_state_dict[key],
                                                                    omap_state_dict[key])
                }
                grouped_changed = self._group_by_prefix(changed, prefix_list)
                keep_connection = {
                    key: omap_state_dict[key]
                    for key in added_keys
                    if key.startswith(GatewayState.CONNECTED_HOST_PREFIX)
                }

                # Handle some special cases in which we don't need to delete and re-add
                ns_lb_group_changed = []
                ns_visibility_changed = []
                ns_location_changed = []
                ns_trash_image_changed = []
                ns_auto_resize_changed = []
                only_host_key_changed = []
                only_subsystem_key_changed = []
                only_subsystem_network_changed = []
                only_subsystem_use_group_config_network_mask_changed = []
                subsystem_several_changes = []
                auto_listener_add = []
                for key in list(changed.keys()):
                    if key.startswith(GatewayState.NAMESPACE_PREFIX):
                        old_req = self._parse_namespace_req(local_state_dict[key])
                        if old_req is None:
                            continue
                        new_req = self._parse_namespace_req(omap_state_dict[key])
                        if new_req is None:
                            continue
                        if old_req == new_req:
                            changed.pop(key, None)
                            if GatewayState.NAMESPACE_PREFIX in grouped_changed:
                                if key in grouped_changed[GatewayState.NAMESPACE_PREFIX]:
                                    grouped_changed[GatewayState.NAMESPACE_PREFIX].pop(key, None)
                            continue
                        if self.namespace_need_to_be_re_added(old_req, new_req):
                            # a namespace field we don't know to handle has changed
                            # need to delete and re-add the namespace
                            continue
                        new_lb_grp_id = self.namespace_lb_group_id_changed(old_req, new_req)
                        if new_lb_grp_id is not None:
                            self.logger.debug(f"Found {key} where the load balancing group id "
                                              f"has changed. The new group id is {new_lb_grp_id}")
                            ns_lb_group_changed.append((key, new_lb_grp_id))

                        new_visibility = self.namespace_visibility_changed(old_req, new_req)
                        if new_visibility is not None:
                            self.logger.debug(f"Found {key} where the visibility has changed. "
                                              f"The new visibility is {new_visibility}")
                            ns_visibility_changed.append((key, new_visibility))

                        (should_process, new_location) = self.namespace_location_changed(old_req,
                                                                                         new_req)
                        if should_process:
                            self.logger.debug(f"Found {key} where the location has changed. "
                                              f"The new location is {new_location}")
                            ns_location_changed.append((key, new_location))

                        new_trash_image = self.namespace_trash_image_changed(old_req, new_req)
                        if new_trash_image is not None:
                            self.logger.debug(f"Found {key} where the RBD trash image "
                                              f"flag has changed. "
                                              f"The new flag is {new_trash_image}")
                            ns_trash_image_changed.append((key, new_trash_image))

                        new_disable_auto_resize = self.namespace_auto_resize_changed(old_req,
                                                                                     new_req)
                        if new_disable_auto_resize is not None:
                            self.logger.debug(f"Found {key} where the auto resize "
                                              f"flag has changed. "
                                              f"The new flag is {new_disable_auto_resize}")
                            ns_auto_resize_changed.append((key, new_disable_auto_resize))
                    elif key.startswith(GatewayState.HOST_PREFIX):
                        (should_process,
                         new_dhchap_key,
                         new_key_encrypted,
                         new_ctrlr_dhchap_key,
                         new_ctrlr_key_encrypted) = self.host_only_key_changed(
                             local_state_dict[key],
                             omap_state_dict[key])
                        if should_process:
                            self.logger.debug(f"Found {key} where only the key has changed. The "
                                              f"new DHCHAP key is {new_dhchap_key} and the new "
                                              f"DHCHAP controller key is {new_ctrlr_dhchap_key}")
                            only_host_key_changed.append((key, new_dhchap_key, new_key_encrypted,
                                                          new_ctrlr_dhchap_key,
                                                          new_ctrlr_key_encrypted))
                    elif key.startswith(GatewayState.SUBSYSTEM_PREFIX):
                        only_one_changed = False
                        (should_process,
                         new_dhchap_key,
                         new_key_encrypted) = self.subsystem_only_key_changed(
                            local_state_dict[key],
                            omap_state_dict[key])
                        if should_process:
                            only_one_changed = True
                            self.logger.debug(f"Found {key} where only the key has changed. The "
                                              f"new DHCHAP key is {new_dhchap_key}")
                            only_subsystem_key_changed.append((key,
                                                               new_dhchap_key,
                                                               new_key_encrypted))
                        (should_process, add_n, del_n) = self.subsystem_only_network_mask_changed(
                            local_state_dict[key],
                            omap_state_dict[key])
                        if should_process:
                            only_one_changed = True
                            self.logger.debug(f"Found {key} where only the network has changed.")
                            only_subsystem_network_changed.append((key, add_n, del_n))
                        (should_process,
                         new_use_conf) = self.subsystem_only_use_group_config_network_mask_changed(
                            local_state_dict[key],
                            omap_state_dict[key])
                        if should_process:
                            only_one_changed = True
                            self.logger.debug(f"Found {key} where only "
                                              f"use_group_config_network_masks has changed. "
                                              f"The new value is {new_use_conf}")
                            only_subsystem_use_group_config_network_mask_changed.append(
                                (key, new_use_conf))
                        subsys_nqn = None
                        if not only_one_changed:
                            subsys_nqn = self.break_subsystem_key(key)
                        if subsys_nqn:
                            steps = self.subsystem_several_changes_steps(subsys_nqn,
                                                                         local_state_dict[key],
                                                                         omap_state_dict[key])
                            if steps:
                                (key_changed, new_dhchap_key, new_key_encrypted,
                                 before_removals, after_additions) = steps
                                step_keys = [step[0] for step in before_removals + after_additions]
                                self.logger.debug(f"Found {key} where several fields have "
                                                  f"changed. Key changed: {key_changed}, "
                                                  f"steps: {step_keys}")
                                if key_changed:
                                    only_subsystem_key_changed.append((key,
                                                                       new_dhchap_key,
                                                                       new_key_encrypted))
                                subsystem_several_changes.append((key, subsys_nqn,
                                                                  before_removals,
                                                                  after_additions))
                for key in added.keys():
                    if key.startswith(GatewayState.SUBSYSTEM_PREFIX):
                        subsystem = self._parse_subsystem_req(omap_state_dict[key])
                        if subsystem.network_mask or subsystem.use_group_config_network_masks:
                            auto_listener_add.append(subsystem)

                for ns_key, new_lb_grp in ns_lb_group_changed:
                    ns_nqn = None
                    ns_nsid = None
                    try:
                        changed.pop(ns_key, None)
                    except Exception:
                        self.logger.exception(f"Exception removing {ns_key} from {changed}")
                    (ns_nqn, ns_nsid) = self.break_namespace_key(ns_key)
                    if ns_nqn and ns_nsid:
                        try:
                            lbgroup_key = GatewayState.build_namespace_lbgroup_key(ns_nqn, ns_nsid)
                            req = pb2.namespace_change_load_balancing_group_req(
                                subsystem_nqn=ns_nqn,
                                nsid=ns_nsid,
                                anagrpid=new_lb_grp)
                            json_req = json_format.MessageToJson(
                                req,
                                preserving_proto_field_name=True,
                                including_default_value_fields=True)
                            added[lbgroup_key] = json_req
                        except Exception:
                            self.logger.exception("Exception formatting change namespace "
                                                  "load balancing group request")

                for ns_key, new_visibility in ns_visibility_changed:
                    ns_nqn = None
                    ns_nsid = None
                    try:
                        changed.pop(ns_key, None)
                    except Exception:
                        self.logger.exception(f"Exception removing {ns_key} from {changed}")
                    (ns_nqn, ns_nsid) = self.break_namespace_key(ns_key)
                    if ns_nqn and ns_nsid:
                        try:
                            visibility_key = GatewayState.build_namespace_visibility_key(
                                new_visibility,
                                ns_nqn,
                                ns_nsid)
                            req = pb2.namespace_change_visibility_req(
                                subsystem_nqn=ns_nqn,
                                nsid=ns_nsid,
                                auto_visible=new_visibility,
                                force=True)
                            json_req = json_format.MessageToJson(
                                req,
                                preserving_proto_field_name=True,
                                including_default_value_fields=True)
                            added[visibility_key] = json_req
                        except Exception:
                            self.logger.exception("Exception formatting change namespace "
                                                  "visibility request")

                for ns_key, new_location in ns_location_changed:
                    ns_nqn = None
                    ns_nsid = None
                    try:
                        changed.pop(ns_key, None)
                    except Exception:
                        self.logger.exception(f"Exception removing {ns_key} from {changed}")
                    (ns_nqn, ns_nsid) = self.break_namespace_key(ns_key)
                    if ns_nqn and ns_nsid:
                        try:
                            location_key = GatewayState.build_namespace_location_key(ns_nqn,
                                                                                     ns_nsid)
                            req = pb2.namespace_change_location_req(
                                subsystem_nqn=ns_nqn,
                                nsid=ns_nsid,
                                location=new_location)
                            json_req = json_format.MessageToJson(
                                req,
                                preserving_proto_field_name=True,
                                including_default_value_fields=True)
                            added[location_key] = json_req
                        except Exception:
                            self.logger.exception("Exception formatting change namespace "
                                                  "location request")

                for ns_key, new_trash_image in ns_trash_image_changed:
                    ns_nqn = None
                    ns_nsid = None
                    try:
                        changed.pop(ns_key, None)
                    except Exception:
                        self.logger.exception(f"Exception removing {ns_key} from {changed}")
                    (ns_nqn, ns_nsid) = self.break_namespace_key(ns_key)
                    if ns_nqn and ns_nsid:
                        try:
                            trash_image_key = GatewayState.build_namespace_trash_image_key(ns_nqn,
                                                                                           ns_nsid)
                            req = pb2.namespace_set_rbd_trash_image_req(
                                subsystem_nqn=ns_nqn,
                                nsid=ns_nsid,
                                trash_image=new_trash_image)
                            json_req = json_format.MessageToJson(
                                req,
                                preserving_proto_field_name=True,
                                including_default_value_fields=True)
                            added[trash_image_key] = json_req
                        except Exception:
                            self.logger.exception("Exception formatting set namespace "
                                                  "RBD trash image request")

                for ns_key, new_disable_auto_resize in ns_auto_resize_changed:
                    ns_nqn = None
                    ns_nsid = None
                    try:
                        changed.pop(ns_key, None)
                    except Exception:
                        self.logger.exception(f"Exception removing {ns_key} from {changed}")
                    (ns_nqn, ns_nsid) = self.break_namespace_key(ns_key)
                    if ns_nqn and ns_nsid:
                        try:
                            auto_resize_key = GatewayState.build_namespace_auto_resize_key(ns_nqn,
                                                                                           ns_nsid)
                            req = pb2.namespace_set_auto_resize_req(
                                subsystem_nqn=ns_nqn,
                                nsid=ns_nsid,
                                auto_resize=not new_disable_auto_resize)
                            json_req = json_format.MessageToJson(
                                req,
                                preserving_proto_field_name=True,
                                including_default_value_fields=True)
                            added[auto_resize_key] = json_req
                        except Exception:
                            self.logger.exception("Exception formatting set namespace "
                                                  "auto resize flag request")

                for (host_key, new_dhchap_key, new_key_encrypted, new_dhchap_ctrlr_key,
                     new_ctrlr_key_encrypted) in only_host_key_changed:
                    subsys_nqn = None
                    host_nqn = None
                    try:
                        changed.pop(host_key)
                        (subsys_nqn, host_nqn) = self.break_host_key(host_key)
                    except Exception:
                        self.logger.exception(f"Exception removing {host_key} from {changed}")
                    if host_nqn == "*":
                        self.logger.warning("Something went wrong, host \"*\" can't have "
                                            "DH-HMAC-CHAP keys, ignore")
                        continue
                    if subsys_nqn and host_nqn:
                        try:
                            host_key_key = GatewayState.build_host_key_key(subsys_nqn, host_nqn)
                            if new_key_encrypted and new_dhchap_key:
                                if self.crypto:
                                    new_dhchap_key = self.crypto.decrypt_text(new_dhchap_key)
                                else:
                                    new_dhchap_key = GatewayUtilsCrypto.INVALID_KEY_VALUE
                            if new_ctrlr_key_encrypted and new_dhchap_ctrlr_key:
                                if self.crypto:
                                    new_dhchap_ctrlr_key = self.crypto.decrypt_text(
                                        new_dhchap_ctrlr_key)
                                else:
                                    new_dhchap_ctrlr_key = GatewayUtilsCrypto.INVALID_KEY_VALUE
                            req = pb2.change_host_key_req(subsystem_nqn=subsys_nqn,
                                                          host_nqn=host_nqn,
                                                          dhchap_key=new_dhchap_key,
                                                          dhchap_ctrlr_key=new_dhchap_ctrlr_key)
                            json_req = json_format.MessageToJson(
                                req,
                                preserving_proto_field_name=True,
                                including_default_value_fields=True)
                            added[host_key_key] = json_req
                        except Exception:
                            self.logger.exception("Exception formatting change host key request")

                for subsys_key, new_dhchap_key, new_key_encrypted in only_subsystem_key_changed:
                    subsys_nqn = None
                    try:
                        changed.pop(subsys_key)
                        subsys_nqn = self.break_subsystem_key(subsys_key)
                    except Exception:
                        self.logger.exception(f"Exception removing {subsys_key} from {changed}")
                    if subsys_nqn:
                        try:
                            subsys_key_key = GatewayState.build_subsystem_key_key(subsys_nqn)
                            if new_key_encrypted and new_dhchap_key:
                                if self.crypto:
                                    new_dhchap_key = self.crypto.decrypt_text(new_dhchap_key)
                                else:
                                    new_dhchap_key = GatewayUtilsCrypto.INVALID_KEY_VALUE
                            req = pb2.change_subsystem_key_req(subsystem_nqn=subsys_nqn,
                                                               dhchap_key=new_dhchap_key)
                            json_req = json_format.MessageToJson(
                                req,
                                preserving_proto_field_name=True,
                                including_default_value_fields=True)
                            added[subsys_key_key] = json_req
                        except Exception:
                            self.logger.exception("Exception formatting change subsystem "
                                                  "key request")
                for subsys_key, new_use_conf in \
                        only_subsystem_use_group_config_network_mask_changed:
                    subsys_nqn = None
                    try:
                        changed.pop(subsys_key)
                        subsys_nqn = self.break_subsystem_key(subsys_key)
                    except Exception:
                        self.logger.exception(f"Exception removing {subsys_key} from {changed}")
                    if subsys_nqn:
                        try:
                            group_config_network_mask_key = \
                                GatewayState.build_subsystem_use_group_config_network_masks_key(
                                    subsys_nqn)
                            req = pb2.set_subsystem_use_group_config_network_masks_req(
                                subsystem_nqn=subsys_nqn,
                                use_group_config_network_masks=new_use_conf)
                            json_req = json_format.MessageToJson(
                                req,
                                preserving_proto_field_name=True,
                                including_default_value_fields=True)
                            added[group_config_network_mask_key] = json_req
                        except Exception:
                            self.logger.exception("Exception formatting subsystem default "
                                                  "network mask request")
                for subsys_key, add_n, delete_n in only_subsystem_network_changed:
                    subsys_nqn = None
                    try:
                        changed.pop(subsys_key)
                        subsys_nqn = self.break_subsystem_key(subsys_key)
                    except Exception:
                        self.logger.exception(f"Exception removing {subsys_key} from {changed}")
                    if subsys_nqn:
                        try:
                            for network_subnet in add_n:
                                req = pb2.add_subsystem_network_req(subsystem_nqn=subsys_nqn,
                                                                    network_mask=network_subnet)
                                nadd_key = GatewayState.build_subsystem_network_add_key(
                                    subsys_nqn, network_subnet)
                                json_req = json_format.MessageToJson(
                                    req,
                                    preserving_proto_field_name=True,
                                    including_default_value_fields=True)
                                changed[nadd_key] = json_req
                            for network_subnet in delete_n:
                                req = pb2.del_subsystem_network_req(subsystem_nqn=subsys_nqn,
                                                                    network_mask=network_subnet)
                                ndel_key = GatewayState.build_subsystem_network_del_key(
                                    subsys_nqn, network_subnet)
                                json_req = json_format.MessageToJson(
                                    req,
                                    preserving_proto_field_name=True,
                                    including_default_value_fields=True)
                                changed[ndel_key] = json_req
                        except Exception:
                            self.logger.exception("Exception formatting add/del subsystem "
                                                  "network request")
                for subsys_key, _, _, _ in subsystem_several_changes:
                    changed.pop(subsys_key, None)
                for subsystem_req in auto_listener_add:
                    subsystem_nqn = subsystem_req.subsystem_nqn
                    autolistener_key = GatewayState.build_subsystem_network_mask_key(subsystem_nqn)
                    json_req = json_format.MessageToJson(subsystem_req)
                    added[autolistener_key] = json_req

                if len(ns_lb_group_changed) > 0 or len(only_host_key_changed) > 0 or \
                   len(only_subsystem_key_changed) > 0 or len(ns_visibility_changed) > 0 or \
                   len(ns_location_changed) > 0 or len(ns_trash_image_changed) > 0 or \
                   len(ns_auto_resize_changed) > 0 or len(auto_listener_add) > 0 or \
                   len(only_subsystem_network_changed) > 0 or \
                   len(only_subsystem_use_group_config_network_mask_changed) > 0 or \
                   len(subsystem_several_changes) > 0:
                    grouped_changed = self._group_by_prefix(changed, prefix_list)

                    if len(only_subsystem_key_changed) > 0:
                        prefix_list += [GatewayState.SUBSYSTEM_KEY_PREFIX]
                    if len(only_subsystem_use_group_config_network_mask_changed) > 0:
                        prefix_list += [
                            GatewayState.SUBSYSTEM_USE_GROUP_CONFIG_NETWORK_MASKS_PREFIX]
                    if len(ns_lb_group_changed) > 0:
                        prefix_list += [GatewayState.NAMESPACE_LB_GROUP_PREFIX]
                    if len(ns_location_changed) > 0:
                        prefix_list += [GatewayState.NAMESPACE_LOCATION_PREFIX]
                    if len(ns_trash_image_changed) > 0:
                        prefix_list += [GatewayState.NAMESPACE_TRASH_IMAGE_PREFIX]
                    if len(ns_auto_resize_changed) > 0:
                        prefix_list += [GatewayState.NAMESPACE_AUTO_RESIZE_PREFIX]
                    if len(only_host_key_changed) > 0:
                        prefix_list += [GatewayState.HOST_KEY_PREFIX]
                    grouped_added = self._group_by_prefix(added, prefix_list)

                # Find OMAP removals
                removed_keys = local_state_keys - omap_state_keys
                removed = {key: local_state_dict[key]
                           for key in removed_keys
                           if not key.startswith(GatewayState.CONNECTED_HOST_PREFIX)
                           }
                for key in list(keep_connection.keys()):
                    host_key = GatewayState.convert_connected_host_key_to_host_key(key)
                    if (host_key not in removed) and (host_key not in changed):
                        self.logger.debug(f"host {host_key} not in removed list, delete it "
                                          f"from keep connection list")
                        keep_connection.pop(key, None)
                removed_host_keys = [key for key in removed.keys()
                                     if key.startswith(GatewayState.HOST_PREFIX)
                                     ]
                changed_host_keys = [key for key in changed.keys()
                                     if key.startswith(GatewayState.HOST_PREFIX)
                                     ]
                for key in (removed_host_keys + changed_host_keys):
                    [subsys, hnqn] = self.break_host_key(key)
                    if (subsys is None) or (hnqn is None):
                        continue
                    conn_key = GatewayState.build_connected_host_key(subsys, hnqn, None)
                    found = False
                    for k in keep_connection:
                        if k.startswith(conn_key):
                            found = True
                            break
                        elif (k + GatewayState.OMAP_KEY_DELIMITER) == conn_key:
                            found = True
                            break
                    if not found:
                        self.logger.debug(f"Found removed host {key} which is not in the keep "
                                          f"connection list")
                        set_connected_req = pb2.set_keep_host_connected_req(
                            subsystem_nqn=subsys,
                            host_nqn=hnqn,
                            keep_connected=False)
                        json_req = json_format.MessageToJson(
                            set_connected_req, preserving_proto_field_name=True,
                            including_default_value_fields=True)
                        keep_connection[conn_key] = json_req

                removed.update(keep_connection)
                grouped_removed = self._group_by_prefix(removed, prefix_list)

                # Handle OMAP removals and remove outdated changed components
                for _, subsys_nqn, before_removals, _ in subsystem_several_changes:
                    self._update_subsystem_steps(subsys_nqn, before_removals)
                grouped_removed.update(grouped_changed)
                if grouped_removed:
                    prefix_list_copy = prefix_list.copy()
                    self._adjust_prefix_list_for_removal(prefix_list_copy)
                    self._update_call_rpc(grouped_removed, False, prefix_list_copy)
                # Handle OMAP additions and add updated changed components
                grouped_added.update(grouped_changed)
                if grouped_added:
                    self._update_call_rpc(grouped_added, True, prefix_list)
                for _, subsys_nqn, _, after_additions in subsystem_several_changes:
                    self._update_subsystem_steps(subsys_nqn, after_additions)

                # Update local state and version
                self.local.reset(omap_state_dict)
                self.omap.set_local_version(omap_version)
                self.logger.info(f"Update complete ({local_version} -> {omap_version}) "
                                 f"({self.id_text}).")

        if not self.first_update_over:
            self.first_update_over_time = time.time()
            self.first_update_over = True
            self.logger.info(f"Initialization is over ({self.id_text}).")

        return True

    def _adjust_prefix_list_for_removal(self, prefixes):
        """Before reversing prefix list for removal, we need to adjust namespace visibility"""
        assert GatewayState.NAMESPACE_VISIBILITY_ON_PREFIX in prefixes
        assert GatewayState.NAMESPACE_VISIBILITY_OFF_PREFIX in prefixes
        prefixes.remove(GatewayState.NAMESPACE_VISIBILITY_ON_PREFIX)
        prefixes.remove(GatewayState.NAMESPACE_VISIBILITY_OFF_PREFIX)
        prefixes.insert(0, GatewayState.NAMESPACE_VISIBILITY_ON_PREFIX)
        prefixes.append(GatewayState.NAMESPACE_VISIBILITY_OFF_PREFIX)

    def _group_by_prefix(self, state_update, prefix_list):
        """Groups state update by key prefixes."""
        grouped_state_update = defaultdict(dict)
        for key, val in state_update.items():
            for prefix in prefix_list:
                if key.startswith(prefix):
                    grouped_state_update[prefix][key] = val
        return grouped_state_update

    def _update_subsystem_steps(self, subsys_nqn, steps):
        """Calls the RPCs of a subsystem change one by one, updating the local subsystem
           entry after each one, as the next RPC validates against it."""
        for state_key, json_req, is_add_req, entry in steps:
            self.gateway_rpc_caller({state_key: json_req}, is_add_req, self.break_update_interval)
            self.local.add_subsystem(subsys_nqn, entry)

    def _update_call_rpc(self, grouped_state_update, is_add_req, prefix_list):
        """Calls to initiate gateway RPCs in necessary component order."""
        if is_add_req:
            for prefix in prefix_list:
                component_update = grouped_state_update.get(prefix, {})
                if component_update:
                    self.gateway_rpc_caller(component_update, True, self.break_update_interval)
        else:
            for prefix in list(reversed(prefix_list)):
                component_update = grouped_state_update.get(prefix, {})
                if component_update:
                    self.gateway_rpc_caller(component_update, False, self.break_update_interval)
