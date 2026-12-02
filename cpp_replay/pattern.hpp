// Port of pattern_detector.py
#pragma once
#include "pressure.hpp"

struct Cand {
    std::string symbol;
    double ts = 0;
    bool is_buy = true;
    int ptype = P_EXPLOSIVE;
    double trigger_price = 0, structural_stop_level = 0, pattern_strength = 0;
    int zone = Z_NONE;
    std::string eod_tag = "EOD_NEUTRAL";
    double eod_deliv_ratio = 1.0;
};

inline double clampd(double v, double lo = 0.0, double hi = 100.0) { return v < lo ? lo : (v > hi ? hi : v); }
inline double scaled(double v, double lo, double hi, double pts) {
    if (hi <= lo) return 0.0;
    return clampd((v - lo) / (hi - lo), 0.0, 1.0) * pts;
}

class PatternDetector {
public:
    explicit PatternDetector(const std::unordered_map<std::string, Eod>* eod) : eod_(eod) {}

    const Eod& eod_of(const std::string& sym) const {
        static const Eod neutral;
        auto it = eod_->find(sym);
        return it == eod_->end() ? neutral : it->second;
    }

    bool pack(const Snap& s, bool buy, int ptype, double stop, double strength, int zone, Cand& c) const {
        const Eod& e = eod_of(*s.symbol);
        c.symbol = *s.symbol; c.ts = s.ts; c.is_buy = buy; c.ptype = ptype;
        c.trigger_price = s.ltp;
        c.structural_stop_level = pyround(stop, 2);
        c.zone = zone;
        c.pattern_strength = pyround(clampd(strength, 0.0, 100.0), 1);
        c.eod_tag = e.eod_tag;
        c.eod_deliv_ratio = e.deliv_qty_ratio;
        return true;
    }

    bool detect(const Snap& s, const Rep& p, Cand& c) const {
        if (s.is_nifty) return false;
        if (!s.is_5m_clean || s.ltp <= 0 || s.atr <= 0) return false;
        return explosive(s, p, c) || absorption(s, p, c) || stealth(s, p, c);
    }

    bool explosive(const Snap& s, const Rep& p, Cand& c) const {
        const Ohlcv &c1 = s.c1m, &c5 = s.c5m, &c15 = s.c15m;
        double ltp = s.ltp, atp = s.atp, atr = s.atr, rvol = s.rvol_5m;
        if (rvol < 2.5 || c5.o <= 0 || atp <= 0) return false;
        double move5 = c5.c - c5.o;
        double body5_pct = (std::fabs(move5) / c5.o) * 100.0;
        double body1_pct = (c1.ready && c1.o > 0) ? (std::fabs(c1.c - c1.o) / c1.o) * 100.0 : 0.0;
        if (std::fabs(move5) < 1.2 * atr) return false;
        int cvd_dir = s.is_15m_clean ? p.slope_15m : p.slope_5m;
        double dh = s.day_high, dl = s.day_low;

        bool burst_up = (body5_pct >= 0.60) || (body1_pct >= 0.35 && c1.c > c1.o);
        if (move5 > 0 && burst_up && p.clv_5m >= 0.75 && ltp > atp && cvd_dir == S_UP) {
            if (s.is_15m_clean && p.slope_5m == S_DOWN) return false;
            bool brk_15m = s.is_15m_clean && c15.h > 0 && ltp >= c15.h * 0.9995;
            bool brk_day = dh > 0 && ltp >= dh * 0.9995;
            if (brk_15m || brk_day) {
                double stop = (ltp - c5.l) <= 1.5 * atr ? c5.l : pmax(atp, (c5.o + ltp) * 0.5);
                double st = scaled(rvol, 2.5, 5.0, 40.0) + scaled(p.clv_5m, 0.75, 1.0, 35.0) +
                            scaled(move5 / atr, 1.2, 2.5, 25.0);
                return pack(s, true, P_EXPLOSIVE, stop, st, Z_NONE, c);
            }
        }
        bool burst_dn = (body5_pct >= 0.60) || (body1_pct >= 0.35 && c1.c < c1.o);
        if (move5 < 0 && burst_dn && p.clv_5m <= 0.25 && ltp < atp && cvd_dir == S_DOWN) {
            if (s.is_15m_clean && p.slope_5m == S_UP) return false;
            bool brk_15m = s.is_15m_clean && c15.l > 0 && ltp <= c15.l * 1.0005;
            bool brk_day = dl > 0 && ltp <= dl * 1.0005;
            if (brk_15m || brk_day) {
                double stop = (c5.h - ltp) <= 1.5 * atr ? c5.h : pmin(atp, (c5.o + ltp) * 0.5);
                double st = scaled(rvol, 2.5, 5.0, 40.0) + scaled(1.0 - p.clv_5m, 0.75, 1.0, 35.0) +
                            scaled(std::fabs(move5) / atr, 1.2, 2.5, 25.0);
                return pack(s, false, P_EXPLOSIVE, stop, st, Z_NONE, c);
            }
        }
        return false;
    }

    int absorption_zone(double extreme, bool buy, const Snap& s, const Eod& e) const {
        double tol = 0.35 * s.atr;
        if (s.atp > 0 && std::fabs(extreme - s.atp) <= tol) return Z_ATP;
        double day_lvl = buy ? s.day_low : s.day_high;
        if (day_lvl > 0 && std::fabs(extreme - day_lvl) <= tol) return Z_DAY_EXTREME;
        double prev_ext = buy ? e.prev_low : e.prev_high;
        double prev_cls = e.prev_close != 0.0 ? e.prev_close : s.prev_close;
        if (prev_ext > 0 && std::fabs(extreme - prev_ext) <= tol) return Z_PREV_DAY;
        if (prev_cls > 0 && std::fabs(extreme - prev_cls) <= tol) return Z_PREV_DAY;
        return Z_NONE;
    }

    bool absorption(const Snap& s, const Rep& p, Cand& c) const {
        const Ohlcv &c1 = s.c1m, &c5 = s.c5m;
        double ltp = s.ltp, atr = s.atr, rvol = s.rvol_5m;
        double rng5 = c5.h - c5.l;
        if (rvol < 2.5 || !c1.ready || rng5 < pmax(0.10, ltp * 0.0025)) return false;
        if (rng5 < ltp * 0.0040 && rng5 < 0.8 * atr) return false;
        const Eod& e = eod_of(*s.symbol);

        double low_wick = (pmin(c5.o, c5.c) - c5.l) / rng5;
        if (low_wick >= 0.65 && p.clv_5m >= 0.65 && p.clv_1m >= 0.65 && c1.c >= c1.o) {
            int zone = absorption_zone(c5.l, true, s, e);
            if (zone != Z_NONE) {
                double div_bonus = p.cvd_div == D_BULL ? 15.0 : 0.0;
                double st = scaled(low_wick, 0.65, 0.90, 35.0) + scaled(rvol, 2.5, 5.0, 30.0) +
                            scaled(p.clv_5m, 0.65, 1.0, 10.0) + scaled(p.clv_1m, 0.65, 1.0, 10.0) + div_bonus;
                return pack(s, true, P_ABSORPTION, c5.l, st, zone, c);
            }
        }
        double up_wick = (c5.h - pmax(c5.o, c5.c)) / rng5;
        if (up_wick >= 0.65 && p.clv_5m <= 0.35 && p.clv_1m <= 0.35 && c1.c <= c1.o) {
            int zone = absorption_zone(c5.h, false, s, e);
            if (zone != Z_NONE) {
                double div_bonus = p.cvd_div == D_BEAR ? 15.0 : 0.0;
                double st = scaled(up_wick, 0.65, 0.90, 35.0) + scaled(rvol, 2.5, 5.0, 30.0) +
                            scaled(1.0 - p.clv_5m, 0.65, 1.0, 10.0) + scaled(1.0 - p.clv_1m, 0.65, 1.0, 10.0) +
                            div_bonus;
                return pack(s, false, P_ABSORPTION, c5.h, st, zone, c);
            }
        }
        return false;
    }

    bool stealth(const Snap& s, const Rep& p, Cand& c) const {
        if (!s.is_15m_clean) return false;
        const Seg &s1 = s.seg1, &s2 = s.seg2, &s3 = s.seg3;
        const Ohlcv& c15 = s.c15m;
        double ltp = s.ltp, atp = s.atp, atr = s.atr;
        if (atp <= 0 || c15.o <= 0 || s1.o <= 0 || s1.c <= 0 || s2.c <= 0 || s3.o <= 0) return false;
        double avg_rvol = (s1.rvol + s2.rvol + s3.rvol) / 3.0;
        if (avg_rvol < 1.3 || s3.rvol < 1.1) return false;
        double leg1 = (std::fabs(s1.c - s1.o) / s1.o) * 100.0;
        double leg2 = (std::fabs(s2.c - s1.c) / s1.c) * 100.0;
        double leg3 = pmax(std::fabs(s3.c - s2.c) / s2.c, std::fabs(s3.c - s3.o) / s3.o) * 100.0;
        if (pmax3(leg1, leg2, leg3) > 0.60) return false;
        double move15 = ltp - c15.o;
        double move15_pct = (std::fabs(move15) / c15.o) * 100.0;
        if (move15_pct < 0.75 || std::fabs(move15) < 1.5 * atr) return false;

        bool atp_up = (p.atp_slope_5m >= 0.0) && (p.atp_slope_15m >= 0.0);
        bool atp_dn = (p.atp_slope_5m <= 0.0) && (p.atp_slope_15m <= 0.0);
        double a15 = (s.atp_15m_ago.has && s.atp_15m_ago.v != 0.0) ? s.atp_15m_ago.v : atp;
        double atp_floor = pmin(atp, a15), atp_ceil = pmax(atp, a15);

        if (move15 > 0 && s3.h > s2.h && s2.h > s1.h && s3.l >= s2.l && s2.l >= s1.l && s3.c > s2.c &&
            s2.c > s1.c && ltp > atp && c15.l >= (atp_floor - 0.15 * atr) && s3.l >= (atp - 0.15 * atr) && atp_up &&
            p.rvwap_dir == S_UP && p.clv_15m >= 0.70 && p.clv_5m >= 0.60 && p.slope_15m == S_UP) {
            double accel = s3.rvol >= s2.rvol ? 10.0 : 0.0;
            double st = scaled(p.clv_15m, 0.70, 1.0, 35.0) + scaled(avg_rvol, 1.3, 2.8, 30.0) +
                        scaled(move15 / atr, 1.5, 3.0, 25.0) + accel;
            return pack(s, true, P_STEALTH, s3.l, st, Z_NONE, c);
        }
        if (move15 < 0 && s3.h <= s2.h && s2.h <= s1.h && s3.l < s2.l && s2.l < s1.l && s3.c < s2.c &&
            s2.c < s1.c && ltp < atp && c15.h <= (atp_ceil + 0.15 * atr) && s3.h <= (atp + 0.15 * atr) && atp_dn &&
            p.rvwap_dir == S_DOWN && p.clv_15m <= 0.30 && p.clv_5m <= 0.40 && p.slope_15m == S_DOWN) {
            double accel = s3.rvol >= s2.rvol ? 10.0 : 0.0;
            double st = scaled(1.0 - p.clv_15m, 0.70, 1.0, 35.0) + scaled(avg_rvol, 1.3, 2.8, 30.0) +
                        scaled(std::fabs(move15) / atr, 1.5, 3.0, 25.0) + accel;
            return pack(s, false, P_STEALTH, s3.h, st, Z_NONE, c);
        }
        return false;
    }

private:
    const std::unordered_map<std::string, Eod>* eod_;
};
