#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstdio>
#include <new>
#include <system_error>
#include <thread>
#include <vector>

#include "config.h"

using Clock = std::chrono::steady_clock;

namespace {
constexpr auto OUTLIER_LIMIT = std::chrono::microseconds(200);
constexpr std::size_t QUEUE_SIZE = 65536;

// В очередь копируем значения, так как основной поток сразу начинает новый раунд.
struct StrokaCsv {
    unsigned long long number;
    long long exchange_ns;
    int lost;
    long long node_ns[NODE_COUNT];  // -1 означает пустую ячейку
};

std::vector<StrokaCsv> ochered;
std::atomic<std::size_t> dobavleno{0};
std::atomic<std::size_t> zapisano{0};
std::atomic<bool> zavershenie{false};
std::atomic<int> oshibka_zapisi{0};
std::thread potok_csv;
std::FILE* csv = nullptr;

unsigned long long measured_rounds = 0;
unsigned long long outliers = 0;
unsigned long long lost_packets = 0;
long long minimum_ns = 0;
long long maximum_ns = 0;
long double sum_ns = 0;

long long v_nanosekundy(Clock::duration d) {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(d).count();
}

// Единственный производитель. Если диск отстаёт, ждём свободное место без потери строк.
bool dobavit_v_ochered(const StrokaCsv& row) {
    const auto index = dobavleno.load(std::memory_order_relaxed);
    while (index - zapisano.load(std::memory_order_acquire) == QUEUE_SIZE) {
        if (oshibka_zapisi.load() != 0) return false;
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ochered[index % QUEUE_SIZE] = row;
    // Публикуем индекс только после копирования всех полей.
    dobavleno.store(index + 1, std::memory_order_release);
    return true;
}

void zapis_stroki(const StrokaCsv& row) {
    std::fprintf(csv, "%llu;", row.number);
    if (row.lost == 0) std::fprintf(csv, "%lld", row.exchange_ns);
    std::fprintf(csv, ";%d", row.lost);
    for (long long ns : row.node_ns) {
        std::fputc(';', csv);
        if (ns >= 0) std::fprintf(csv, "%lld", ns);
    }
    std::fputc('\n', csv);
}

// Единственный потребитель. После сигнала остановки дочитывает очередь до конца.
void zapis_v_fone() {
    std::size_t index = 0;
    for (;;) {
        const bool last = zavershenie.load(std::memory_order_acquire);
        const auto end = dobavleno.load(std::memory_order_acquire);
        if (index == end) {
            if (last) return;
            std::this_thread::sleep_for(std::chrono::milliseconds(2));
            continue;
        }
        while (index != end) {
            zapis_stroki(ochered[index % QUEUE_SIZE]);
            if (std::ferror(csv)) {
                oshibka_zapisi.store(errno ? errno : EIO);
                return;
            }
            ++index;
        }
        // После чтения разрешаем потоку обмена использовать эти ячейки повторно.
        zapisano.store(index, std::memory_order_release);
        if (std::fflush(csv) != 0) {
            oshibka_zapisi.store(errno ? errno : EIO);
            return;
        }
    }
}
}  // namespace

bool oshibka_csv() {
    return oshibka_zapisi.load(std::memory_order_relaxed) != 0;
}

bool otkrytie_csv(const char* path) {
    try {
        ochered.resize(QUEUE_SIZE);
    } catch (const std::bad_alloc&) {
        errno = ENOMEM;
        return false;
    }
    csv = std::fopen(path, "w");
    if (csv == nullptr) return false;
    std::fputs("round;exchange_ns;lost", csv);
    for (int node = 0; node < NODE_COUNT; ++node) std::fprintf(csv, ";node%d_ns", node);
    std::fputc('\n', csv);
    if (std::ferror(csv) || std::fflush(csv) != 0) {
        const int error = errno ? errno : EIO;
        std::fclose(csv);
        errno = error;
        return false;
    }
    dobavleno = 0;
    zapisano = 0;
    oshibka_zapisi = 0;
    zavershenie = false;
    try {
        potok_csv = std::thread(zapis_v_fone);
    } catch (const std::system_error& error) {
        std::fclose(csv);
        errno = error.code().value();
        return false;
    }
    return true;
}

// Время и счётчики вычисляет поток обмена. Форматирование выполняет поток CSV.
void zapis_raunda(unsigned long long round, int lost, Clock::time_point origin,
                  const Clock::time_point* events, const bool* has) {
    StrokaCsv row{round, 0, lost, {}};
    for (int node = 0; node < NODE_COUNT; ++node) {
        row.node_ns[node] = has[node] ? v_nanosekundy(events[node] - origin) : -1;
        if (row.node_ns[node] > row.exchange_ns) row.exchange_ns = row.node_ns[node];
    }
    lost_packets += static_cast<unsigned long long>(lost);
    if (lost == 0) {
        const auto elapsed = row.exchange_ns;
        if (measured_rounds == 0 || elapsed < minimum_ns) minimum_ns = elapsed;
        if (elapsed > maximum_ns) maximum_ns = elapsed;
        ++measured_rounds;
        sum_ns += elapsed;
        if (elapsed >= v_nanosekundy(OUTLIER_LIMIT)) ++outliers;
    }
    dobavit_v_ochered(row);
}

void zapis_propuskov(unsigned long long first, unsigned long long last) {
    StrokaCsv row{first, 0, NODE_COUNT - 1, {}};
    for (auto& ns : row.node_ns) ns = -1;
    for (;;) {
        lost_packets += row.lost;
        if (!dobavit_v_ochered(row) || row.number == last) break;
        ++row.number;
    }
}

void vyvod_raunda(unsigned long long round, int lost) {
    std::printf("Round %llu: %d packet(s) lost\n", round, lost);
    std::fflush(stdout);
}

int zakrytie_csv() {
    zavershenie.store(true, std::memory_order_release);
    potok_csv.join();
    const int result = std::fclose(csv);
    if (oshibka_csv()) {
        errno = oshibka_zapisi.load();
        return EOF;
    }
    return result;
}

void vyvod_statistiki() {
    std::printf("Total: measured=%llu, min/avg/max=%.3f/%.3f/%.3f us, "
                ">=200 us=%llu, lost packets=%llu\n",
                measured_rounds, minimum_ns / 1000.0,
                measured_rounds ? static_cast<double>(sum_ns / measured_rounds / 1000) : 0.0,
                maximum_ns / 1000.0, outliers, lost_packets);
}
