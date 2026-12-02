// Shared helpers that reproduce Python float/rounding/time behaviour exactly.
#pragma once
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <string>
#include <vector>
#include <algorithm>
#include <utility>

using i64 = long long;
static const double IST_OFFSET = 19800.0;  // config.IST = UTC+05:30 fixed

// Python round(x, n): correctly rounded decimal (glibc printf is exact, half-even on exact ties)
inline double pyround(double x, int n) {
    char buf[64];
    std::snprintf(buf, sizeof buf, "%.*f", n, x);
    return std::strtod(buf, nullptr);
}
// Python round(x) -> int, banker's rounding
inline double pyround0(double x) { return std::nearbyint(x); }

// Python max()/min() keep the FIRST of equal items
inline double pmax(double a, double b) { return (b > a) ? b : a; }
inline double pmin(double a, double b) { return (b < a) ? b : a; }
inline double pmax3(double a, double b, double c) { return pmax(pmax(a, b), c); }
inline double pmin3(double a, double b, double c) { return pmin(pmin(a, b), c); }

// datetime.fromtimestamp(ts, IST): microsecond half-even rounding like CPython, then hour/minute
inline i64 ist_seconds(double ts) {
    double ip;
    double fp = std::modf(ts, &ip);
    double us = std::nearbyint(fp * 1e6);
    if (us >= 1e6) ip += 1.0;
    else if (us < 0) ip -= 1.0;  // negative ts never happens here
    return (i64)ip + 19800;
}
inline int ist_hhmm(double ts) {
    i64 s = ist_seconds(ts) % 86400;
    if (s < 0) s += 86400;
    return (int)(s / 3600) * 100 + (int)((s % 3600) / 60);
}
inline std::string ist_hms(double ts) {
    i64 s = ist_seconds(ts) % 86400;
    if (s < 0) s += 86400;
    char b[16];
    std::snprintf(b, sizeof b, "%02d:%02d:%02d", (int)(s / 3600), (int)((s % 3600) / 60), (int)(s % 60));
    return b;
}

// statistics.median
inline double py_median(std::vector<double> v) {
    std::sort(v.begin(), v.end());
    size_t n = v.size();
    if (n % 2 == 1) return v[n / 2];
    return (v[n / 2 - 1] + v[n / 2]) / 2.0;
}

// f"{n:,}"
inline std::string fmt_int_comma(i64 n) {
    std::string s = std::to_string(n < 0 ? -n : n), out;
    int c = 0;
    for (int i = (int)s.size() - 1; i >= 0; --i) {
        out.insert(out.begin(), s[i]);
        if (++c % 3 == 0 && i > 0) out.insert(out.begin(), ',');
    }
    return n < 0 ? "-" + out : out;
}
// f"{x:,.2f}"
inline std::string fmt_comma2(double x) {
    char b[64];
    std::snprintf(b, sizeof b, "%.2f", x);
    std::string s = b, sign;
    if (!s.empty() && s[0] == '-') { sign = "-"; s = s.substr(1); }
    size_t dot = s.find('.');
    std::string ip = s.substr(0, dot), fp = s.substr(dot), out;
    int c = 0;
    for (int i = (int)ip.size() - 1; i >= 0; --i) {
        out.insert(out.begin(), ip[i]);
        if (++c % 3 == 0 && i > 0) out.insert(out.begin(), ',');
    }
    return sign + out + fp;
}
inline std::string fmtf(const char* f, double x) {
    char b[64];
    std::snprintf(b, sizeof b, f, x);
    return b;
}
inline std::string g17(double x) { return fmtf("%.17g", x); }

// Optional double (Python None)
struct Opt {
    bool has = false;
    double v = 0.0;
    Opt() {}
    Opt(double x) : has(true), v(x) {}
};
inline std::string g17o(const Opt& o) { return o.has ? g17(o.v) : "None"; }

// String labels used by the Python engines
enum Slope { S_FLAT, S_UP, S_DOWN };
enum Div { D_NONE, D_BULL, D_BEAR };
enum Reclaim { R_NONE, R_BULL, R_BEAR };
enum Regime { G_NEUTRAL, G_LONG_BUILDUP, G_SHORT_BUILDUP, G_SHORT_COVERING, G_LONG_UNWINDING };
enum DataMode { M_CASH_ONLY, M_FULL_FNO };
enum BasisStatus { B_OK, B_STALE, B_CASH_ONLY };
enum PType { P_EXPLOSIVE, P_ABSORPTION, P_STEALTH };
enum Zone { Z_NONE, Z_ATP, Z_DAY_EXTREME, Z_PREV_DAY };

inline const char* slope_s(int s) { static const char* n[] = {"FLAT", "UP", "DOWN"}; return n[s]; }
inline const char* div_s(int s) { static const char* n[] = {"NONE", "BULLISH_DIV", "BEARISH_DIV"}; return n[s]; }
inline const char* reclaim_s(int s) { static const char* n[] = {"NONE", "BULLISH", "BEARISH"}; return n[s]; }
inline const char* regime_s(int s) {
    static const char* n[] = {"NEUTRAL", "LONG_BUILDUP", "SHORT_BUILDUP", "SHORT_COVERING", "LONG_UNWINDING"};
    return n[s];
}
inline const char* mode_s(int s) { static const char* n[] = {"CASH_ONLY", "FULL_FNO"}; return n[s]; }
inline const char* bstat_s(int s) { static const char* n[] = {"OK", "STALE", "CASH_ONLY"}; return n[s]; }
inline const char* ptype_s(int s) { static const char* n[] = {"EXPLOSIVE", "ABSORPTION", "STEALTH_TREND"}; return n[s]; }
inline const char* zone_s(int s) { static const char* n[] = {"NONE", "ATP", "DAY_EXTREME", "PREV_DAY"}; return n[s]; }

struct Eod {  // eod_loader.load_eod_context() row (neutral defaults)
    double prev_high = 0.0, prev_low = 0.0, prev_close = 0.0;
    double atr_seed = 0.0, vol_5m_seed = 1.0, deliv_qty_ratio = 1.0;
    std::string eod_tag = "EOD_NEUTRAL";
    bool found = false;  // symbol present in eod_map (Nifty 200 list)
};

struct Tick {
    double ts = 0;
    int seg = 0;  // 0 CASH, 1 INDEX, 2 FUT, 3 other
    std::string symbol;
    double ltp = 0, atp = 0, bid = 0, ask = 0, prev_close = 0, day_high = 0, day_low = 0;
    i64 cum_vol = 0, oi = 0;
};
