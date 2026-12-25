#include "config.h"
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>

extern "C" int LLVMFuzzerTestOneInput(const std::uint8_t* data, std::size_t size) {
    Config cfg;
    const char* error = nullptr;
    if (!razbor_nastroek(reinterpret_cast<const char*>(data), size, cfg, &error)) {
        // Ошибочный ввод не должен частично менять конфигурацию.
        const Config defaults;
        if (error == nullptr || std::strcmp(cfg.group, defaults.group) != 0 ||
            cfg.port != defaults.port || cfg.loss_timeout_ms != defaults.loss_timeout_ms ||
            cfg.silence_timeout_s != defaults.silence_timeout_s ||
            cfg.start_timeout_s != defaults.start_timeout_s || cfg.csv[0] != '\0') std::abort();
        return 0;
    }
    char text[1024];
    const int length = std::snprintf(text, sizeof(text),
        "group=%s\nport=%d\nloss_timeout_ms=%d\nsilence_timeout_s=%d\nstart_timeout_s=%d\ncsv=%s\n",
        cfg.group, cfg.port, cfg.loss_timeout_ms, cfg.silence_timeout_s, cfg.start_timeout_s, cfg.csv);
    if (length < 0 || static_cast<std::size_t>(length) >= sizeof(text)) std::abort();
    Config parsed;
    if (!razbor_nastroek(text, static_cast<std::size_t>(length), parsed, &error) ||
        std::strcmp(cfg.group, parsed.group) != 0 || std::strcmp(cfg.csv, parsed.csv) != 0 ||
        cfg.port != parsed.port || cfg.loss_timeout_ms != parsed.loss_timeout_ms ||
        cfg.silence_timeout_s != parsed.silence_timeout_s || cfg.start_timeout_s != parsed.start_timeout_s) {
        std::abort();
    }
    return 0;
}
