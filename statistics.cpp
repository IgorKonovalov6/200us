#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <cerrno>

using Clock = std::chrono::steady_clock;

// Для корректного открытия таблицы в русской версии Excel используется разделитель «точка с запятой».
constexpr char CSV_SEP = ';';

// Строгий предел: длительность от 200 мкс включительно считается выбросом.
constexpr auto OUTLIER_LIMIT = std::chrono::microseconds(200);
// Размер буфера CSV. Строки накапливаются в памяти и записываются на диск при завершении программы,
// поэтому запись на диск не задерживает обмен. При переполнении буфера данные сбрасываются на диск.
constexpr std::size_t CSV_BUFFER_SIZE = 256u * 1024 * 1024;

namespace {
char* csv_buffer = nullptr;
unsigned long long measured_rounds = 0;
unsigned long long outliers = 0;
unsigned long long lost_packets = 0;
long long minimum_ns = 0;
long long maximum_ns = 0;
long double sum_ns = 0;

long long to_ns(Clock::duration d) {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(d).count();
}
}  // namespace

// Открывает CSV и формирует заголовок round;exchange_ns;lost;node0_ns;node1_ns;...
std::FILE* open_csv(const char* path, int node_count) {
    std::FILE* csv = std::fopen(path, "w");
    if (csv == nullptr) return nullptr;
    // Буфер заполняется заранее, чтобы страницы памяти не выделялись во время измерений.
    csv_buffer = static_cast<char*>(std::malloc(CSV_BUFFER_SIZE));
    if (csv_buffer == nullptr) {
        std::fclose(csv);
        errno = ENOMEM;
        return nullptr;
    }
    std::memset(csv_buffer, 0, CSV_BUFFER_SIZE);
    if (std::setvbuf(csv, csv_buffer, _IOFBF, CSV_BUFFER_SIZE) != 0) {
        std::fclose(csv);
        std::free(csv_buffer);
        csv_buffer = nullptr;
        errno = EIO;
        return nullptr;
    }
    std::fprintf(csv, "round%cexchange_ns%clost", CSV_SEP, CSV_SEP);
    for (int node = 0; node < node_count; ++node) std::fprintf(csv, "%cnode%d_ns", CSV_SEP, node);
    std::fputc('\n', csv);
    return csv;
}

// Добавляет строку раунда: events[k] содержит момент события узла k, а has[k] показывает его наличие.
// lost хранит число непринятых пакетов. Время указывается в наносекундах относительно origin;
// пустое поле означает отсутствие пакета. Длительность возвращается только для полного раунда.
Clock::duration write_round(std::FILE* csv, unsigned long long round, int lost, Clock::time_point origin,
                            const Clock::time_point* events, const bool* has, int node_count) {
    Clock::time_point end = origin;
    for (int node = 0; node < node_count; ++node) {
        if (has[node] && events[node] > end) end = events[node];
    }
    lost_packets += static_cast<unsigned long long>(lost);
    if (lost == 0) {
        const auto elapsed = to_ns(end - origin);
        if (measured_rounds == 0 || elapsed < minimum_ns) minimum_ns = elapsed;
        if (elapsed > maximum_ns) maximum_ns = elapsed;
        ++measured_rounds;
        sum_ns += elapsed;
        if (end - origin >= OUTLIER_LIMIT) ++outliers;
    }
    std::fprintf(csv, "%llu%c", round, CSV_SEP);
    if (lost == 0) std::fprintf(csv, "%lld", to_ns(end - origin));
    std::fprintf(csv, "%c%d", CSV_SEP, lost);
    for (int node = 0; node < node_count; ++node) {
        std::fputc(CSV_SEP, csv);
        if (has[node]) std::fprintf(csv, "%lld", to_ns(events[node] - origin));
    }
    std::fputc('\n', csv);
    return lost == 0 ? end - origin : Clock::duration::zero();
}

// Записывает раунды first..last, за которые узел не получил ни одного пакета.
void write_silent_rounds(std::FILE* csv, unsigned long long first, unsigned long long last, int node_count) {
    for (unsigned long long round = first; round <= last; ++round) {
        lost_packets += static_cast<unsigned long long>(node_count - 1);
        std::fprintf(csv, "%llu%c%c%d", round, CSV_SEP, CSV_SEP, node_count - 1);
        for (int node = 0; node < node_count; ++node) std::fputc(CSV_SEP, csv);
        std::fputc('\n', csv);
    }
}

// Печатает только раунды с потерями и выбросы: вывод в консоль на каждый раунд замедляет обмен.
void print_round(unsigned long long round, int lost, Clock::duration exchange) {
    if (lost > 0) {
        std::printf("Round %llu: %d packet(s) lost\n", round, lost);
    } else if (exchange >= OUTLIER_LIMIT) {
        std::printf("Round %llu: %.1f us\n", round, std::chrono::duration<double, std::micro>(exchange).count());
    } else {
        return;
    }
    std::fflush(stdout);
}

int close_csv(std::FILE* csv) {
    const bool write_error = std::ferror(csv) != 0;
    const int result = std::fclose(csv);
    std::free(csv_buffer);
    csv_buffer = nullptr;
    if (write_error && result == 0) errno = EIO;
    return write_error ? EOF : result;
}

void print_statistics() {
    std::printf("Total: measured=%llu, min/avg/max=%.3f/%.3f/%.3f us, "
                ">=200 us=%llu, lost packets=%llu\n",
                measured_rounds, minimum_ns / 1000.0,
                measured_rounds ? static_cast<double>(sum_ns / measured_rounds / 1000) : 0.0,
                maximum_ns / 1000.0, outliers, lost_packets);
}
