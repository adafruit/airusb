import esphome.codegen as cg
import esphome.config_validation as cv
from esphome.const import CONF_ID, CONF_PORT

CODEOWNERS = []
DEPENDENCIES = []
AUTO_LOAD = []

CONF_VBUS_PIN = "vbus_pin"
CONF_USB_AUDIO = "usb_audio"
CONF_BULK_OUT_ACK = "bulk_out_ack"
BULK_OUT_ACK_MODES = {"auto": 0, "early": 1, "completion": 2}

usbip_ns = cg.esphome_ns.namespace("usbip")
USBIPComponent = usbip_ns.class_("USBIPComponent", cg.Component)

CONFIG_SCHEMA = cv.Schema(
    {
        cv.GenerateID(): cv.declare_id(USBIPComponent),
        cv.Optional(CONF_PORT, default=3240): cv.port,
        # Optional: GPIO number that switches 5 V on the USB-A port (e.g. the EN
        # pin of a load switch). Lets the firmware power-cycle ("replug") a
        # device that is stuck after a session died mid-transfer.
        cv.Optional(CONF_VBUS_PIN): cv.int_range(min=0, max=54),  # P4 has GPIO0-54
        # Optional (experimental): USB audio devices (DACs, headsets). Gives the
        # USB controller's periodic FIFO room for audio packets (up to 384 B).
        # Off by default: the FIFO split is then the stock one.
        cv.Optional(CONF_USB_AUDIO, default=False): cv.boolean,
        # When a bulk OUT URB is acknowledged to the client:
        #   early      - as soon as its data is queued (fast, hides Wi-Fi latency,
        #                but USB errors on that data never reach the client)
        #   completion - when the device has accepted it, with the real status
        #   auto       - early for printer (07) / vendor-specific (ff) interfaces,
        #                completion for everything else (e.g. mass storage)
        cv.Optional(CONF_BULK_OUT_ACK, default="auto"): cv.one_of(*BULK_OUT_ACK_MODES, lower=True),
    }
).extend(cv.COMPONENT_SCHEMA)


async def to_code(config):
    var = cg.new_Pvariable(config[CONF_ID])
    await cg.register_component(var, config)

    cg.add(var.set_port(config[CONF_PORT]))
    if CONF_VBUS_PIN in config:
        cg.add(var.set_vbus_pin(config[CONF_VBUS_PIN]))
    cg.add(var.set_usb_audio(config[CONF_USB_AUDIO]))
    cg.add(var.set_bulk_out_ack(BULK_OUT_ACK_MODES[config[CONF_BULK_OUT_ACK]]))

    cg.add_build_flag("-DCONFIG_USB_OTG_SUPPORTED=1")
