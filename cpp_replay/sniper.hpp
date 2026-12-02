// Port of sniper_filter.py (values from config.py are passed in through SniperCfg)
#pragma once
#include <unordered_map>
#include "pattern.hpp"

struct SniperCfg {
    int start_hhmm = 925, end_hhmm = 1500;
    double base_min = 85.0, tight_min = 90.0;
    int tighten_after = 3, daily_max = 5;
    double hold_sec = 20.0, hyst = 2.0, cd_same = 90 * 60.0, cd_opp = 30 * 60.0;
    double max_spread = 0.12, min_risk_pct = 0.35, max_risk_pct = 1.25, max_atp_ext = 2.2;
    double runaway = 2.4, max_day_chg = 3.5, burst_win = 300.0;
    int burst_max = 2, max_pending = 3;
    double abort_cd_sec = 60.0;
};

struct NiftyState { double ltp = 0, day_chg_pct = 0, chg_15m_pct = 0; std::string trend = "SIDEWAYS"; bool ready = false; };

struct Breakdown { double clv_rvol, atp, oi_basis, cvd, rs_pattern, eod, live_scaled; };

struct Alert {
    double ts; std::string symbol; bool is_buy; int ptype; double score; Breakdown bd;
    int quota_used, quota_max;
    double entry_low, entry_high, stop_loss, risk_pct, target_1, target_2, atr, clv_pct, rvol_5m, atp_gap_atr;
    std::string atp_dir; Opt oi_change_15m_pct; int oi_regime; Opt basis_change_15m_pct; int cvd_dir;
    std::string eod_tag; double eod_deliv_ratio; int data_mode; std::string obstacle_note;
};

inline double round_tick(double price) { return pyround(pyround0(price * 20.0) / 20.0, 2); }

inline double stock_15m_chg(const Snap& s) {
    const Ohlcv& bar = (s.c15m.ready && s.c15m.o > 0) ? s.c15m : s.c5m;
    return bar.o > 0 ? ((bar.c - bar.o) / bar.o) * 100.0 : 0.0;
}

inline double final_score(double p1, double p2, double p3, double p4, double p5, double p6, int mode, Breakdown& bd) {
    double live_max = mode == M_CASH_ONLY ? 70.0 : 90.0;
    double live = (p1 + p2 + p3 + p4 + p5) * 100.0 / live_max;
    bd = Breakdown{pyround(p1, 1), pyround(p2, 1), pyround(p3, 1), pyround(p4, 1), pyround(p5, 1), pyround(p6, 1),
                   pyround(live, 1)};
    return pyround(pmin(100.0, live + p6), 1);
}

struct Pending {
    std::string sym; Cand cand; double start_ts, trigger_price, init_score; bool had_div;
};

class SniperFilter {
public:
    SniperFilter(const std::unordered_map<std::string, Eod>* eod, const SniperCfg& cfg) : eod_(eod), cfg_(cfg) {}

    std::vector<Pending> pending;                       // insertion order kept, like the Python dict
    std::vector<std::pair<std::string, i64>> rejects;   // reason -> count, first-seen order
    int alerts_sent = 0;
    i64 aborts = 0;
    FILE* trace = nullptr;                              // optional reject trace (for compare.py)
    double cur_ts = 0;
    const std::string* cur_sym = nullptr;

    void reject(const std::string& reason) {
        bool found = false;
        for (auto& kv : rejects) if (kv.first == reason) { kv.second++; found = true; break; }
        if (!found) rejects.emplace_back(reason, 1);
        if (trace) std::fprintf(trace, "R|%s|%s|%s\n", g17(cur_ts).c_str(), cur_sym ? cur_sym->c_str() : "", reason.c_str());
    }
    double active_min() const { return alerts_sent >= cfg_.tighten_after ? cfg_.tight_min : cfg_.base_min; }
    void on_disconnect() { if (!pending.empty()) { aborts += (i64)pending.size(); pending.clear(); } }
    int find_pending(const std::string& sym) const {
        for (size_t i = 0; i < pending.size(); ++i) if (pending[i].sym == sym) return (int)i;
        return -1;
    }

    bool in_cooldown(const std::string& sym, bool buy, double ts) const {
        auto it = cooldowns_.find(sym);
        if (it == cooldowns_.end()) return false;
        double limit = (buy == it->second.second) ? cfg_.cd_same : cfg_.cd_opp;
        return (ts - it->second.first) < limit;
    }

    const char* time_and_spread(const Snap& s, double ts) const {
        int hhmm = ist_hhmm(ts);
        if (hhmm < cfg_.start_hhmm || hhmm >= cfg_.end_hhmm) return "G1_TIME";
        double bid = s.bid, ask = s.ask, ltp = s.ltp;
        if (bid <= 0 || ask <= 0 || ask < bid || ltp <= 0) return "G2_ZERO_BOOK";
        if (((ask - bid) / ltp) * 100.0 > cfg_.max_spread) return "G2_SPREAD";
        return nullptr;
    }

    std::string hard_guards(const Cand& c, const Snap& s, const Rep& p, const NiftyState& n, double ts) const {
        if (const char* e = time_and_spread(s, ts)) return e;
        bool buy = c.is_buy;
        int pt = c.ptype;
        double ltp = s.ltp, atp = s.atp, gap = p.atp_gap_atr, day_chg = s.day_chg_pct;
        if (buy && (gap > cfg_.max_atp_ext || day_chg > cfg_.max_day_chg)) return "G3_OVEREXTENDED";
        if (!buy && (gap < -cfg_.max_atp_ext || day_chg < -cfg_.max_day_chg)) return "G3_OVEREXTENDED";
        double n15 = n.chg_15m_pct;
        double rs = stock_15m_chg(s) - n15;
        if (buy && n15 < -0.20 && rs < 0.80) return "G4_NIFTY_WEAK";
        if (!buy && n15 > 0.20 && rs > -0.80) return "G4_NIFTY_STRONG";

        double clv5 = buy ? p.clv_5m : (1.0 - p.clv_5m);
        double clv15 = buy ? p.clv_15m : (1.0 - p.clv_15m);
        double clv1 = buy ? p.clv_1m : (1.0 - p.clv_1m);
        bool side_ok = buy ? (ltp > atp) : (ltp < atp);
        bool slope_ok = buy ? (p.atp_slope_5m > 0.0) : (p.atp_slope_5m < 0.0);
        int opp_rv = buy ? S_DOWN : S_UP;
        bool rv_not_against = p.rvwap_dir != opp_rv;
        bool rv_ok = p.rvwap_dir == (buy ? S_UP : S_DOWN);
        int want_cvd = buy ? S_UP : S_DOWN, want_div = buy ? D_BULL : D_BEAR;
        int reg = p.oi_regime;
        bool bad_oi = buy ? (reg == G_SHORT_COVERING || reg == G_SHORT_BUILDUP)
                          : (reg == G_LONG_UNWINDING || reg == G_LONG_BUILDUP);
        if (pt == P_EXPLOSIVE) {
            if (clv5 < 0.75) return "G5_CLV_EXPLOSIVE";
            if (!(side_ok && (slope_ok || rv_ok) && rv_not_against)) return "G5_ATP_EXPLOSIVE";
            if (p.data_mode == M_FULL_FNO && bad_oi) return std::string("G5_OI_") + regime_s(reg);
        } else if (pt == P_STEALTH) {
            if (clv15 < 0.70 || clv5 < 0.60) return "G5_CLV_STEALTH";
            if (!(side_ok && (slope_ok || rv_ok) && rv_not_against)) return "G5_ATP_STEALTH";
            if (p.data_mode == M_FULL_FNO && bad_oi) return std::string("G5_OI_") + regime_s(reg);
        } else {
            if (clv5 < 0.65 || clv1 < 0.65) return "G5_CLV_ABSORPTION";
            if (c.zone == Z_ATP) {
                if (buy ? (ltp < atp) : (ltp > atp)) return "G5_ABSORB_ATP_RECLAIM";
            } else {
                double mid5 = (s.c5m.h + s.c5m.l) * 0.5;
                if (buy ? (ltp < mid5) : (ltp > mid5)) return "G5_ABSORB_MIDPOINT";
                if (p.slope_5m != want_cvd && p.cvd_div != want_div && clv1 < 0.70) return "G5_ABSORB_TURN";
            }
        }

        if (p.data_mode == M_CASH_ONLY) {
            if (pt == P_STEALTH) {
                if ((s.seg1.rvol + s.seg2.rvol + s.seg3.rvol) / 3.0 < 1.6) return "G5_CASH_RVOL_STEALTH";
            } else if (s.rvol_5m < 2.8) {
                return "G5_CASH_RVOL";
            }
            int cvd_active = (pt == P_ABSORPTION || !s.is_15m_clean) ? p.slope_5m : p.slope_15m;
            if (cvd_active != want_cvd && !(pt == P_ABSORPTION && p.cvd_div == want_div)) return "G5_CASH_CVD";
        }
        return "";
    }

    double compute_score(const Cand& c, const Snap& s, const Rep& p, const NiftyState& n, Breakdown& bd) const {
        bool buy = c.is_buy;
        int pt = c.ptype;
        if (pt == P_ABSORPTION) {
            double d5 = buy ? p.clv_5m : (1.0 - p.clv_5m);
            double d1 = buy ? p.clv_1m : (1.0 - p.clv_1m);
            double clv_pts = (d5 >= 0.80 ? 8.0 : (d5 >= 0.72 ? 6.0 : 4.0)) + (d1 >= 0.80 ? 4.0 : (d1 >= 0.65 ? 2.5 : 0.0));
            double rv = s.rvol_5m;
            double rvol_pts = rv >= 3.5 ? 13.0 : (rv >= 2.8 ? 11.0 : 9.0);
            double p1 = clv_pts + rvol_pts;
            double dir_gap = buy ? p.atp_gap_atr : -p.atp_gap_atr;
            double p2;
            if (c.zone == Z_ATP) {
                bool reclaim_ok = p.atp_reclaim == (buy ? R_BULL : R_BEAR);
                p2 = 16.0 + (reclaim_ok ? 4.0 : 0.0);
            } else {
                p2 = (dir_gap >= -1.8 ? 14.0 : 10.0) + (d5 >= 0.72 ? 6.0 : 3.0);
            }
            double p3 = 0.0;
            if (p.data_mode == M_FULL_FNO) {
                int want_reg = buy ? G_LONG_BUILDUP : G_SHORT_BUILDUP;
                int squeeze = buy ? G_SHORT_COVERING : G_LONG_UNWINDING;
                double oi_pts = p.oi_regime == want_reg ? 10.0
                                : ((p.oi_regime == G_NEUTRAL || p.oi_regime == squeeze) ? 9.0 : 4.0);
                double b_pts = 0.0;
                if (p.basis_status == B_OK && p.basis_15m.has) {
                    double db = buy ? p.basis_15m.v : -p.basis_15m.v;
                    b_pts = db >= 0.05 ? 10.0 : (db >= 0.03 ? 7.0 : (db >= 0.01 ? 4.0 : 0.0));
                }
                p3 = oi_pts + b_pts;
            }

            int want_cvd = buy ? S_UP : S_DOWN, want_div = buy ? D_BULL : D_BEAR;
            i64 streak = buy ? p.cvd_streak_1m : -p.cvd_streak_1m;
            double turn_pts = p.slope_5m == want_cvd ? 7.0 : (streak >= 1 ? 3.0 : 0.0);
            double div_pts = p.cvd_div == want_div ? 8.0 : (streak >= 2 ? 4.0 : 0.0);
            double p4 = turn_pts + div_pts;
            double n15 = n.chg_15m_pct;
            bool n_ok = buy ? (n15 >= -0.15) : (n15 <= 0.15);
            double pstr = c.pattern_strength;
            double p5 = (pstr >= 80.0 ? 7.0 : (pstr >= 65.0 ? 5.0 : 3.0)) + (n_ok ? 3.0 : 0.0);
            double p6 = c.eod_tag == (buy ? "EOD_ACCUMULATION" : "EOD_DISTRIBUTION") ? 10.0 : 0.0;
            return final_score(p1, p2, p3, p4, p5, p6, p.data_mode, bd);
        }

        double raw_clv = pt == P_STEALTH ? p.clv_15m : p.clv_5m;
        double dir_clv = buy ? raw_clv : (1.0 - raw_clv);
        double clv_pts = dir_clv >= 0.85 ? 12.0 : (dir_clv >= 0.75 ? 9.0 : (dir_clv >= 0.65 ? 6.0 : 0.0));
        double rvol_pts;
        if (pt == P_STEALTH) {
            double rv = (s.seg1.rvol + s.seg2.rvol + s.seg3.rvol) / 3.0;
            rvol_pts = rv >= 2.5 ? 13.0 : (rv >= 1.8 ? 10.0 : (rv >= 1.3 ? 8.0 : 4.0));
        } else {
            double rv = s.rvol_5m;
            rvol_pts = rv >= 3.5 ? 13.0 : (rv >= 2.8 ? 11.0 : (rv >= 2.5 ? 10.0 : 5.0));
        }
        double p1 = clv_pts + rvol_pts;

        double dg = buy ? p.atp_gap_atr : -p.atp_gap_atr;
        double loc_pts;
        if (0.2 <= dg && dg <= 1.2) loc_pts = 10.0;
        else if ((0.0 <= dg && dg < 0.2) || (1.2 < dg && dg <= 1.8)) loc_pts = 6.0;
        else if (1.8 < dg && dg <= 2.2) loc_pts = 3.0;
        else loc_pts = 0.0;
        bool atp_ok = buy ? (p.atp_slope_5m > 0.0 || p.atp_slope_15m > 0.0) : (p.atp_slope_5m < 0.0 || p.atp_slope_15m < 0.0);
        bool rv_ok = p.rvwap_dir == (buy ? S_UP : S_DOWN);
        double slope_pts = (atp_ok && rv_ok) ? 8.0 : ((atp_ok || rv_ok) ? 4.0 : 0.0);
        double reclaim_pts = p.atp_reclaim == (buy ? R_BULL : R_BEAR) ? 2.0 : 0.0;
        double p2 = loc_pts + pmin(10.0, slope_pts + reclaim_pts);

        double p3 = 0.0;
        if (p.data_mode == M_FULL_FNO) {
            int want_reg = buy ? G_LONG_BUILDUP : G_SHORT_BUILDUP;
            const Opt& oi15 = p.oi_15m;
            double oi_pts;
            if (p.oi_regime == want_reg)
                oi_pts = (oi15.has && oi15.v >= 1.0) ? 12.0 : ((oi15.has && oi15.v >= 0.40) ? 8.0 : 6.0);
            else if (p.oi_regime == G_NEUTRAL) oi_pts = 3.0;
            else oi_pts = 0.0;
            double b_pts = 0.0;
            if (p.basis_status == B_OK && p.basis_15m.has) {
                double db = buy ? p.basis_15m.v : -p.basis_15m.v;
                b_pts = db >= 0.08 ? 8.0 : (db >= 0.04 ? 5.0 : (db >= 0.01 ? 2.0 : 0.0));
            }
            p3 = oi_pts + b_pts;
        }

        int want_cvd = buy ? S_UP : S_DOWN;
        int cvd_active = s.is_15m_clean ? p.slope_15m : p.slope_5m;
        double dir_ratio = buy ? p.cvd_day_ratio : -p.cvd_day_ratio;
        double cvd_flow = (cvd_active == want_cvd && dir_ratio >= 0.25) ? 10.0 : (cvd_active == want_cvd ? 6.0 : 0.0);
        int want_div = buy ? D_BULL : D_BEAR;
        i64 streak = buy ? p.cvd_streak_1m : -p.cvd_streak_1m;
        double cvd_bonus = (p.cvd_div == want_div || streak >= 3) ? 5.0 : (streak == 2 ? 2.5 : 0.0);
        double p4 = cvd_flow + cvd_bonus;

        double n15 = n.chg_15m_pct;
        double rs = stock_15m_chg(s) - n15;
        double dir_rs = buy ? rs : -rs;
        bool n_aligned = buy ? (n15 >= 0.0) : (n15 <= 0.0);
        double rs_pts = dir_rs >= 0.50 ? 5.0 : (n_aligned ? 3.0 : 1.0);
        double pstr = c.pattern_strength;
        double str_pts = pstr >= 80.0 ? 5.0 : (pstr >= 60.0 ? 3.0 : 1.5);
        double p5 = rs_pts + str_pts;
        double p6 = c.eod_tag == (buy ? "EOD_ACCUMULATION" : "EOD_DISTRIBUTION") ? 10.0 : 0.0;
        return final_score(p1, p2, p3, p4, p5, p6, p.data_mode, bd);
    }

    bool trade_plan(const Cand& c, const Snap& s, const Rep& p, double score, const Breakdown& bd, double ts,
                    Alert& a) const {
        bool buy = c.is_buy;
        double ltp = s.ltp, atr = s.atr, sl_lvl = c.structural_stop_level;
        double band = pmin(0.20 * atr, ltp * 0.0015);
        double min_risk = ltp * (cfg_.min_risk_pct / 100.0);
        double max_risk = pmin(ltp * (cfg_.max_risk_pct / 100.0), pmax(ltp * 0.0075, 1.8 * atr));
        double entry_low, entry_high, stop_loss, eff_risk, t1, t2;
        if (buy) {
            entry_low = round_tick(ltp);
            entry_high = round_tick(ltp + band);
            double sl_atr = ltp - (1.2 * atr);
            double sl_struct = (0 < sl_lvl && sl_lvl < ltp) ? (sl_lvl - 0.15 * atr) : sl_atr;
            double sl_raw = pmin(sl_atr, sl_struct);
            double nat = ltp - sl_raw;
            if (nat > max_risk) return false;
            double risk = pmax(nat, min_risk);
            stop_loss = round_tick(ltp - risk);
            eff_risk = ltp - stop_loss;
            t1 = round_tick(ltp + 2.0 * eff_risk);
            t2 = round_tick(ltp + 3.0 * eff_risk);
        } else {
            entry_high = round_tick(ltp);
            entry_low = round_tick(ltp - band);
            double sl_atr = ltp + (1.2 * atr);
            double sl_struct = (sl_lvl > ltp) ? (sl_lvl + 0.15 * atr) : sl_atr;
            double sl_raw = pmax(sl_atr, sl_struct);
            double nat = sl_raw - ltp;
            if (nat > max_risk) return false;
            double risk = pmax(nat, min_risk);
            stop_loss = round_tick(ltp + risk);
            eff_risk = stop_loss - ltp;
            t1 = round_tick(ltp - 2.0 * eff_risk);
            t2 = round_tick(ltp - 3.0 * eff_risk);
        }
        if (eff_risk <= 0) return false;
        double risk_pct = pyround((eff_risk / ltp) * 100.0, 2);
        if (risk_pct > cfg_.max_risk_pct + 0.05) return false;

        static const Eod neutral;
        auto it = eod_->find(c.symbol);
        const Eod& e = it == eod_->end() ? neutral : it->second;
        std::string obstacle = "None before Target 1";
        if (buy) {
            double ph = e.prev_high;
            if (ltp < ph && ph < t1) obstacle = "Prev Day High (" + fmtf("%.2f", ph) + ") before Target 1";
        } else {
            double pl = e.prev_low;
            if (t1 < pl && pl < ltp) obstacle = "Prev Day Low (" + fmtf("%.2f", pl) + ") before Target 1";
        }
        a.ts = ts; a.symbol = c.symbol; a.is_buy = buy; a.ptype = c.ptype; a.score = score; a.bd = bd;
        a.quota_used = alerts_sent + 1; a.quota_max = cfg_.daily_max;
        a.entry_low = entry_low; a.entry_high = entry_high; a.stop_loss = stop_loss; a.risk_pct = risk_pct;
        a.target_1 = t1; a.target_2 = t2; a.atr = atr;
        a.clv_pct = buy ? p.buy_pressure_pct_5m : pyround(100.0 - p.buy_pressure_pct_5m, 1);
        a.rvol_5m = s.rvol_5m; a.atp_gap_atr = p.atp_gap_atr;
        a.atp_dir = p.atp_slope_5m > 0 ? "UP" : (p.atp_slope_5m < 0 ? "DOWN" : "FLAT");
        a.oi_change_15m_pct = p.oi_15m; a.oi_regime = p.oi_regime; a.basis_change_15m_pct = p.basis_15m;
        a.cvd_dir = s.is_15m_clean ? p.slope_15m : p.slope_5m;
        a.eod_tag = c.eod_tag; a.eod_deliv_ratio = c.eod_deliv_ratio; a.data_mode = p.data_mode;
        a.obstacle_note = obstacle;
        return true;
    }

    // evaluate(): returns true when a confirmed A+ alert was produced (written to out)
    bool evaluate(const Cand* cand, const Snap& s, const Rep& p, const NiftyState& n, Alert& out);

private:
    bool advance_pending(int idx, const Cand* cand, const Snap& s, const Rep& p, const NiftyState& n, double ts,
                         Alert& out);
    void abort_with(const std::string& sym, double ts, const std::string& reason) {
        aborts++;
        abort_cd_[sym] = ts + cfg_.abort_cd_sec;
        reject(reason);
    }
    const std::unordered_map<std::string, Eod>* eod_;
    SniperCfg cfg_;
    std::unordered_map<std::string, std::pair<double, bool>> cooldowns_;
    std::unordered_map<std::string, double> abort_cd_;
    std::vector<double> recent_5m_;
};

inline bool SniperFilter::advance_pending(int idx, const Cand* cand_in, const Snap& s, const Rep& p,
                                          const NiftyState& n, double ts, Alert& out) {
    Pending& pend = pending[idx];
    if (cand_in && cand_in->is_buy == pend.cand.is_buy && cand_in->ptype == pend.cand.ptype)
        pend.cand.pattern_strength = pmax(pend.cand.pattern_strength, cand_in->pattern_strength);
    const std::string sym = pend.sym;
    const Cand cand = pend.cand;
    bool buy = cand.is_buy;
    double ltp = s.ltp, atp = s.atp, atr = s.atr, trig = pend.trigger_price;
    int want_div = buy ? D_BULL : D_BEAR;
    if (p.cvd_div == want_div) pend.had_div = true;
    bool had_div = pend.had_div;
    double start_ts = pend.start_ts;

    double slip = buy ? (trig - ltp) : (ltp - trig);
    if (slip > pmax(0.25 * atr, trig * 0.0015)) {
        pending.erase(pending.begin() + idx);
        abort_with(sym, ts, "G6_ABORT_SLIP");
        return false;
    }
    bool need_atp = !(cand.ptype == P_ABSORPTION && cand.zone != Z_ATP);
    if (need_atp && atp > 0 && (buy ? (ltp < atp) : (ltp > atp))) {
        pending.erase(pending.begin() + idx);
        abort_with(sym, ts, "G6_ABORT_ATP");
        return false;
    }
    if ((buy && p.atp_gap_atr > cfg_.runaway) || (!buy && p.atp_gap_atr < -cfg_.runaway)) {
        pending.erase(pending.begin() + idx);
        abort_with(sym, ts, "G6_ABORT_RUNAWAY");
        return false;
    }
    if ((ts - start_ts) < cfg_.hold_sec) return false;

    pending.erase(pending.begin() + idx);
    if (alerts_sent >= cfg_.daily_max) { reject("DAILY_CAP"); return false; }
    if (const char* e = time_and_spread(s, ts)) { abort_with(sym, ts, std::string("G6_FINAL_") + e); return false; }

    std::vector<double> keep;
    for (double t : recent_5m_) if ((ts - t) < cfg_.burst_win) keep.push_back(t);
    recent_5m_.swap(keep);
    if ((int)recent_5m_.size() >= cfg_.burst_max) { abort_with(sym, ts, "BURST_CAP_5M"); return false; }

    int pt = cand.ptype;
    if (pt != P_ABSORPTION && p.data_mode == M_FULL_FNO) {
        int reg = p.oi_regime;
        bool bad = buy ? (reg == G_SHORT_COVERING || reg == G_SHORT_BUILDUP) : (reg == G_LONG_UNWINDING || reg == G_LONG_BUILDUP);
        if (bad) { abort_with(sym, ts, std::string("G6_FINAL_OI_") + regime_s(reg)); return false; }
    }

    if ((buy && s.day_chg_pct > cfg_.max_day_chg + 0.5) || (!buy && s.day_chg_pct < -(cfg_.max_day_chg + 0.5))) {
        abort_with(sym, ts, "G6_FINAL_DAY_EXT");
        return false;
    }
    double dir_clv = pt == P_STEALTH ? p.clv_15m : p.clv_5m;
    dir_clv = buy ? dir_clv : (1.0 - dir_clv);
    double min_clv = pt == P_EXPLOSIVE ? 0.72 : (pt == P_STEALTH ? 0.68 : 0.65);
    if (dir_clv < min_clv) { abort_with(sym, ts, "G6_FINAL_CLV"); return false; }

    double n15 = n.chg_15m_pct;
    double rs = stock_15m_chg(s) - n15;
    if ((buy && n15 < -0.20 && rs < 0.80) || (!buy && n15 > 0.20 && rs > -0.80)) {
        abort_with(sym, ts, "G6_FINAL_NIFTY");
        return false;
    }
    Breakdown bd;
    double score;
    if (had_div) {
        Rep pf = p;
        pf.cvd_div = want_div;
        score = compute_score(cand, s, pf, n, bd);
    } else {
        score = compute_score(cand, s, p, n, bd);
    }
    if (score < active_min() - cfg_.hyst) { abort_with(sym, ts, "G6_FINAL_SCORE"); return false; }
    if (!trade_plan(cand, s, p, score, bd, ts, out)) { abort_with(sym, ts, "SL_MAX_RISK_EXCEEDED"); return false; }
    alerts_sent++;
    cooldowns_[sym] = std::make_pair(ts, buy);
    recent_5m_.push_back(ts);
    return true;
}

inline bool SniperFilter::evaluate(const Cand* cand, const Snap& s, const Rep& p, const NiftyState& n, Alert& out) {
    if (s.is_nifty) return false;
    const std::string& sym = *s.symbol;
    double now_ts = s.ts;
    cur_ts = now_ts; cur_sym = s.symbol;

    for (size_t i = 0; i < pending.size();) {
        if ((now_ts - pending[i].start_ts) > (cfg_.hold_sec + 45.0)) {
            pending.erase(pending.begin() + i);
            aborts++;
            reject("G6_ABORT_STALE");
        } else {
            ++i;
        }
    }
    int idx = find_pending(sym);
    if (idx >= 0) return advance_pending(idx, cand, s, p, n, now_ts, out);
    if (!cand) return false;
    if (alerts_sent >= cfg_.daily_max) { reject("DAILY_CAP"); return false; }
    if (in_cooldown(sym, cand->is_buy, now_ts)) { reject("COOLDOWN"); return false; }
    auto cd = abort_cd_.find(sym);
    if (now_ts < (cd == abort_cd_.end() ? 0.0 : cd->second)) { reject("ABORT_COOLDOWN"); return false; }

    std::string err = hard_guards(*cand, s, p, n, now_ts);
    if (!err.empty()) { reject(err); return false; }
    Breakdown bd;
    double score = compute_score(*cand, s, p, n, bd);
    if (score < active_min()) { reject("SCORE_BELOW_MIN"); return false; }
    Alert tmp;
    if (!trade_plan(*cand, s, p, score, bd, now_ts, tmp)) { reject("SL_MAX_RISK_PRECHECK"); return false; }

    if ((int)pending.size() >= cfg_.max_pending) {
        size_t worst = 0;
        for (size_t i = 1; i < pending.size(); ++i)
            if (pending[i].init_score < pending[worst].init_score) worst = i;
        if (score <= pending[worst].init_score) { reject("PENDING_SLOT_OUTRANKED"); return false; }
        pending.erase(pending.begin() + worst);
        aborts++;
    }
    pending.push_back(Pending{sym, *cand, now_ts, s.ltp, score, p.cvd_div == (cand->is_buy ? D_BULL : D_BEAR)});
    return false;
}
