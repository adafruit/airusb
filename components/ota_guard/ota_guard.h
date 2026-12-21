#pragma once

#include "esphome/core/defines.h"
#ifdef USE_OTA_GUARD

#include "esphome/core/component.h"

#include <string>

namespace esphome::ota_guard {

// Only built when the YAML turns OTA on. Makes web uploads (POST /update) need HTTP
// Basic auth with the OTA password (any user name); the native OTA already uses it.
class OtaGuardComponent : public Component {
 public:
  void set_password(const char *password) { this->password_ = password; }
  void setup() override;
  void dump_config() override;
  // Before the OTA components (AFTER_WIFI) add their web handler.
  float get_setup_priority() const override { return setup_priority::BUS; }

  // Constant-time comparison against the YAML password.
  bool check_password(const char *candidate, size_t len) const;

 protected:
  std::string password_;
};

extern OtaGuardComponent *global_ota_guard;  // NOLINT(cppcoreguidelines-avoid-non-const-global-variables)

}  // namespace esphome::ota_guard

#endif  // USE_OTA_GUARD
