#include <chrono>
#include <cstdio>

using Clock = std::chrono::steady_clock;
std::FILE* open_csv(const char*, int);
Clock::duration write_round(std::FILE*, unsigned long long, int, Clock::time_point,
                            const Clock::time_point*, const bool*, int);
void write_silent_rounds(std::FILE*, unsigned long long, unsigned long long, int);
int close_csv(std::FILE*);
void print_statistics();

int main() {
    auto* csv = open_csv("check_statistics.csv", 3);
    if (!csv) return 1;
    const Clock::time_point origin{};
    const bool has[] = {true, true, true};
    for (int i = 0; i < 3; ++i) {
        const Clock::time_point events[] = {
            origin, origin, origin + std::chrono::nanoseconds(199999 + i)};
        write_round(csv, i + 1, 0, origin, events, has, 3);
    }
    const Clock::time_point events[] = {origin, origin, origin};
    const bool partial[] = {true, true, false};
    write_round(csv, 4, 1, origin, events, partial, 3);
    write_silent_rounds(csv, 5, 6, 3);
    if (close_csv(csv) != 0) return 1;
    print_statistics();
}
