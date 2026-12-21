#include "ota_guard.h"
#ifdef USE_OTA_GUARD

#include "esphome/core/helpers.h"
#include "esphome/core/log.h"

#include <cstring>

#ifdef USE_WEBSERVER_OTA
#include "esphome/components/web_server_base/web_server_base.h"
#endif

namespace esphome::ota_guard {

static const char *const TAG = "ota_guard";

OtaGuardComponent *global_ota_guard = nullptr;  // NOLINT(cppcoreguidelines-avoid-non-const-global-variables)

#ifdef USE_WEBSERVER_OTA
// Sits in front of the web OTA handler (/update, from web_server or captive_portal).
// Lets a POST /update through only when the request carries HTTP Basic auth with the
// OTA password; answers everything else itself (401).
class UpdateGuard : public AsyncWebHandler {
 public:
  bool canHandle(AsyncWebServerRequest *request) const override {
    if (request->method() != HTTP_POST)
      return false;
    char url_buf[AsyncWebServerRequest::URL_BUF_SIZE];
    if (request->url_to(url_buf) != "/update")
      return false;
    return !authorized_(request);
  }

  void handleRequest(AsyncWebServerRequest *request) override {
    auto *response = request->beginResponse(401, "text/plain", "OTA password required (any user name).");
    response->addHeader("WWW-Authenticate", "Basic realm=\"AirUSB firmware update\"");
    request->send(response);
  }

 protected:
  static bool authorized_(AsyncWebServerRequest *request) {
    auto header = request->get_header("Authorization");
    if (!header.has_value() || header->compare(0, 6, "Basic ") != 0)
      return false;
    uint8_t decoded[192];  // "user:password"
    size_t n = base64_decode(header->substr(6), decoded, sizeof(decoded));
    const void *colon = memchr(decoded, ':', n);
    if (colon == nullptr)
      return false;
    size_t pos = static_cast<const uint8_t *>(colon) - decoded + 1;
    return global_ota_guard->check_password(reinterpret_cast<const char *>(decoded + pos), n - pos);
  }
};
#endif

void OtaGuardComponent::setup() {
  global_ota_guard = this;
#ifdef USE_WEBSERVER_OTA
  if (web_server_base::global_web_server_base != nullptr)
    web_server_base::global_web_server_base->add_handler_without_auth(new UpdateGuard());  // NOLINT
#endif
}

void OtaGuardComponent::dump_config() {
  ESP_LOGCONFIG(TAG, "OTA guard:\n  Firmware updates over Wi-Fi: on (password from the YAML)");
}

bool OtaGuardComponent::check_password(const char *candidate, size_t len) const {
  if (this->password_.empty() || len != this->password_.size())
    return false;
  uint8_t diff = 0;
  for (size_t i = 0; i < len; i++)
    diff |= static_cast<uint8_t>(candidate[i] ^ this->password_[i]);
  return diff == 0;
}

}  // namespace esphome::ota_guard

#endif  // USE_OTA_GUARD
