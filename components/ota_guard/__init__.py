"""Leaves firmware updates over Wi-Fi (OTA) out of the build unless the YAML asks for them.

captive_portal always auto-loads ESPHome's web upload (POST /update), which never asks
for a password, and ESPHome has no option to turn that off. With ota_guard:
  - no 'ota:' block       : no OTA code is built at all, web upload included.
  - 'ota:' with a password: the native OTA uses it as usual, and web uploads need HTTP
                            Basic auth with the same password (any user name).
  - 'ota:' without one    : the build fails (ESPHome would accept uploads from anyone).
                            The placeholder from secrets.example.yaml fails too.

    ota_guard:

    ota:                  # leave this block out to build without OTA
      - platform: esphome
        password: !secret ota_password
"""

import esphome.codegen as cg
from esphome.components import captive_portal
import esphome.config_validation as cv
from esphome.const import CONF_ID, CONF_OTA, CONF_PASSWORD, CONF_PLATFORM
from esphome.core import CORE
import esphome.final_validate as fv

ota_guard_ns = cg.esphome_ns.namespace("ota_guard")
OtaGuardComponent = ota_guard_ns.class_("OtaGuardComponent", cg.Component)

# The ota_password in secrets.example.yaml: public, so as good as no password.
PLACEHOLDER_PASSWORD = "change-me"

CONFIG_SCHEMA = cv.Schema(
    {
        cv.GenerateID(): cv.declare_id(OtaGuardComponent),
    }
).extend(cv.COMPONENT_SCHEMA)


_captive_portal_auto_load = captive_portal.AUTO_LOAD


def _auto_load_ota_only_if_configured():
    loads = _captive_portal_auto_load()
    if CORE.raw_config and CORE.raw_config.get(CONF_OTA):
        return loads
    return [c for c in loads if c.partition(".")[0] != CONF_OTA]


# Overrides an ESPHome internal. If an ESPHome upgrade changes how this works, the
# final validation below fails the build instead of letting an open /update through.
captive_portal.AUTO_LOAD = _auto_load_ota_only_if_configured


def _esphome_ota_passwords(full_config):
    return [
        c.get(CONF_PASSWORD)
        for c in full_config.get(CONF_OTA, [])
        if c.get(CONF_PLATFORM) == "esphome"
    ]


def _final_validate(config):
    full_config = fv.full_config.get()
    if CONF_OTA not in full_config:
        return
    passwords = _esphome_ota_passwords(full_config)
    if not passwords or not all(passwords):
        raise cv.Invalid(
            "This build includes OTA but has no OTA password. Set a non-empty 'password:' "
            "under 'ota: - platform: esphome', or remove the whole 'ota:' block to build "
            "without OTA"
        )
    if PLACEHOLDER_PASSWORD in passwords:
        raise cv.Invalid(
            f"The OTA password is still '{PLACEHOLDER_PASSWORD}', the example from "
            "secrets.example.yaml that anyone can look up. Set your own ota_password in "
            "secrets.yaml, or remove the whole 'ota:' block to build without OTA"
        )


FINAL_VALIDATE_SCHEMA = _final_validate


async def to_code(config):
    if CONF_OTA not in CORE.config:
        return  # nothing to guard
    cg.add_define("USE_OTA_GUARD")
    var = cg.new_Pvariable(config[CONF_ID])
    await cg.register_component(var, config)
    cg.add(var.set_password(_esphome_ota_passwords(CORE.config)[0]))
