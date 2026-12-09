#include "config.hpp"
#include <cstdint>
#include <cstdlib>

extern "C" int LLVMFuzzerTestOneInput(const std::uint8_t* data, std::size_t size) {
    Config config;
    const std::string_view text(reinterpret_cast<const char*>(data), size);
    if (parse_config(text, config)) {
        if (config.port == 0 || !IN_MULTICAST(ntohl(config.multicast_group.s_addr))) {
            std::abort();
        }
        // Принятый конфиг должен успешно пройти повторный разбор после сериализации.
        char ip[INET_ADDRSTRLEN];
        if (inet_ntop(AF_INET, &config.multicast_group, ip, sizeof(ip)) == nullptr) std::abort();
        const std::string canonical = std::string("multicast_group=") + ip +
                                      "\nport=" + std::to_string(config.port) + "\n";
        Config parsed;
        if (!parse_config(canonical, parsed) || parsed.port != config.port ||
            parsed.multicast_group.s_addr != config.multicast_group.s_addr) std::abort();
    }
    return 0;
}
