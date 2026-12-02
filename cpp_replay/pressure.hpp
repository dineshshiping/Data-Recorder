// Port of pressure_engine.py
#pragma once
#include <deque>
#include <unordered_set>
#include "candle.hpp"

static const double STALE_QUOTE_SEC = 3.0, OI_REF_MAX_AGE_SEC = 1200.0, OI_STALE_SEC = 360.0;

inline double clv_f(double h, double l, double c, double ref_ltp) {
    double rng = h - l;
    if (rng < pmax(0.05, ref_ltp * 0.0005)) return 0.5;
    double val = (c - l) / rng;
    return val < 0.0 ? 0.0 : (val > 1.0 ? 1.0 : val);
}

struct Rep {
    double clv_1m = 0, clv_5m = 0, clv_15m = 0, buy_pressure_pct_5m = 0, proxy_cvd_live = 0;
    int slope_5m = S_FLAT, slope_15m = S_FLAT;
    double cvd_day_ratio = 0;
    int cvd_div = D_NONE;
    i64 cvd_streak_1m = 0;
    double atp_gap_atr = 0, atp_slope_5m = 0, atp_slope_15m = 0;
    int atp_reclaim = R_NONE;
    double rvwap_15m = 0;
    int rvwap_dir = S_FLAT;
    Opt basis_pct, basis_15m, basis_day;
    int basis_status = B_CASH_ONLY;
    Opt oi_15m, oi_day;
    int oi_regime = G_NEUTRAL;
    int data_mode = M_CASH_ONLY;
};

struct CvdPt { i64 ts; double cvd; double p; };
struct OiPt { double ts; i64 oi; double p; };
struct TsVal { i64 ts; double v; };

struct PressureState {
    std::string symbol;
    bool has_fut = false;
    double committed_cvd = 0.0;
    i64 committed_cvd_vol = 0, cvd_streak_1m = 0;
    std::deque<CvdPt> cvd_hist;
    i64 last_below_atp_ts = -1, last_above_atp_ts = -1;
    std::deque<TsVal> rvwap_hist;
    double fut_ltp = 0.0, fut_ts = 0.0;
    i64 fut_oi = 0;
    double last_oi_seen_ts = 0.0;
    std::deque<OiPt> oi_hist;
    i64 morning_oi = 0;
    std::deque<TsVal> basis_hist;
    std::vector<double> morning_basis_samples;
    Opt morning_basis_pct;
    bool morning_basis_locked = false;
    double first_basis_ts = 0.0;

    void on_reconnect(double gap_sec) {
        if (gap_sec <= GAP_RESET_SEC) return;
        cvd_hist.clear(); rvwap_hist.clear(); basis_hist.clear();
        cvd_streak_1m = 0; last_below_atp_ts = -1; last_above_atp_ts = -1;
    }

    void on_fut_tick(const Tick& t) {
        double ltp = t.ltp;
        if (ltp <= 0) return;
        double ts = t.ts;
        if (ts < fut_ts) return;
        i64 oi = t.oi;
        has_fut = true; fut_ltp = ltp; fut_ts = ts;
        if (oi > 0) {
            last_oi_seen_ts = ts;
            if (oi_hist.empty() || oi != oi_hist.back().oi || (ts - oi_hist.back().ts) >= 60.0) {
                oi_hist.push_back(OiPt{ts, oi, ltp});
                double cutoff = ts - 1800.0;
                while (oi_hist.size() > 1 && oi_hist[1].ts < cutoff) oi_hist.pop_front();
            }
            fut_oi = oi;
            if (morning_oi == 0 && ist_hhmm(ts) >= 920) morning_oi = oi;
        }
    }

    void update_morning_basis(double ts, double basis_pct) {
        if (morning_basis_locked) return;
        int hhmm = ist_hhmm(ts);
        if (920 <= hhmm && hhmm < 925) {
            morning_basis_samples.push_back(basis_pct);
            morning_basis_pct = Opt(py_median(morning_basis_samples));
        } else if (hhmm >= 925) {
            if (!morning_basis_samples.empty() && first_basis_ts == 0.0) {
                morning_basis_pct = Opt(py_median(morning_basis_samples));
                morning_basis_samples.clear();
                morning_basis_locked = true;
            } else {
                if (first_basis_ts == 0.0) first_basis_ts = ts;
                morning_basis_samples.push_back(basis_pct);
                morning_basis_pct = Opt(py_median(morning_basis_samples));
                if ((ts - first_basis_ts) >= 30.0) {
                    morning_basis_samples.clear();
                    morning_basis_locked = true;
                }
            }
        }
    }

    void calc_basis(double ts, i64 sec_ts, double ltp, Rep& r) {
        if (!has_fut || fut_ltp <= 0 || ltp <= 0) { r.basis_status = B_CASH_ONLY; return; }
        if (std::fabs(ts - fut_ts) > STALE_QUOTE_SEC) { r.basis_status = B_STALE; return; }
        double basis_pct = ((fut_ltp - ltp) / ltp) * 100.0;
        update_morning_basis(ts, basis_pct);
        if (!basis_hist.empty() && basis_hist.back().ts == sec_ts) basis_hist.back() = TsVal{sec_ts, basis_pct};
        else basis_hist.push_back(TsVal{sec_ts, basis_pct});
        i64 cutoff = sec_ts - PRUNE_SEC;
        while (basis_hist.size() > 1 && basis_hist[1].ts < cutoff) basis_hist.pop_front();

        i64 t_15m = sec_ts - WIN_15M;
        Opt ref_b;
        for (auto it = basis_hist.rbegin(); it != basis_hist.rend(); ++it)
            if (it->ts <= t_15m) { ref_b = Opt(it->v); break; }
        if (!ref_b.has && (sec_ts - basis_hist.front().ts) >= WIN_5M) ref_b = Opt(basis_hist.front().v);

        r.basis_15m = ref_b.has ? Opt(pyround(basis_pct - ref_b.v, 3)) : Opt();
        r.basis_day = morning_basis_pct.has ? Opt(pyround(basis_pct - morning_basis_pct.v, 3)) : Opt();
        r.basis_pct = Opt(pyround(basis_pct, 3));
        r.basis_status = B_OK;
    }

    void calc_oi(double ts, bool is_index, Rep& r) {
        r.oi_15m = Opt(); r.oi_day = Opt(); r.oi_regime = G_NEUTRAL; r.data_mode = M_CASH_ONLY;
        if (is_index || !has_fut || oi_hist.empty() || (ts - last_oi_seen_ts) > OI_STALE_SEC) return;
        i64 curr_oi = fut_oi;
        double curr_p = fut_ltp;
        if (curr_oi <= 0 || curr_p <= 0) return;
        double t_15m = ts - (double)WIN_15M;
        const OiPt* ref = nullptr;
        const OiPt* oldest = nullptr;
        for (auto it = oi_hist.rbegin(); it != oi_hist.rend(); ++it) {
            if (it->ts <= t_15m) {
                if ((ts - it->ts) <= OI_REF_MAX_AGE_SEC) ref = &*it;
                break;
            }
            oldest = &*it;
        }
        if (!ref && oldest && (ts - oldest->ts) >= WIN_5M) ref = oldest;
        Opt oi_chg_day;
        if (morning_oi > 0)
            oi_chg_day = Opt(pyround(((double)(curr_oi - morning_oi) / (double)morning_oi) * 100.0, 2));
        r.data_mode = M_FULL_FNO;
        r.oi_day = oi_chg_day;
        if (!ref || ref->oi <= 0 || ref->p <= 0) return;

        double oi_chg_15m = pyround(((double)(curr_oi - ref->oi) / (double)ref->oi) * 100.0, 2);
        double p_chg_15m = ((curr_p - ref->p) / ref->p) * 100.0;
        bool oi_up = (oi_chg_15m >= 0.40) || (oi_chg_day.has && oi_chg_day.v >= 1.5 && oi_chg_15m >= 0.15);
        bool oi_dn = (oi_chg_15m <= -0.40) || (oi_chg_day.has && oi_chg_day.v <= -1.5 && oi_chg_15m <= -0.15);
        int regime = G_NEUTRAL;
        if (p_chg_15m >= 0.20 && oi_up) regime = G_LONG_BUILDUP;
        else if (p_chg_15m <= -0.20 && oi_up) regime = G_SHORT_BUILDUP;
        else if (p_chg_15m >= 0.20 && oi_dn) regime = G_SHORT_COVERING;
        else if (p_chg_15m <= -0.20 && oi_dn) regime = G_LONG_UNWINDING;
        r.oi_15m = Opt(oi_chg_15m);
        r.oi_regime = regime;
    }

    void update(const Snap& s, Rep& r);
};

inline void PressureState::update(const Snap& s, Rep& r) {
    r = Rep();
    double ts = s.ts;
    i64 sec_ts = (i64)ts;
    double ltp = s.ltp, atp = s.atp, atr = s.atr;
    const Ohlcv &c1 = s.c1m, &c5 = s.c5m, &c15 = s.c15m;
    bool is_index = s.is_nifty;

    double clv_1m = pyround(clv_f(c1.h, c1.l, c1.c, ltp), 3);
    double clv_5m = pyround(clv_f(c5.h, c5.l, c5.c, ltp), 3);
    double clv_15m = pyround(clv_f(c15.h, c15.l, c15.c, ltp), 3);
    double buy_pct_5m = pyround(clv_5m * 100.0, 1);

    if (s.has_completed && !s.bar_1m_completed.corrupted) {
        const Bar1& comp = s.bar_1m_completed;
        double b_clv = clv_f(comp.h, comp.l, comp.c, comp.c);
        committed_cvd += (double)comp.v * (2.0 * b_clv - 1.0);
        committed_cvd_vol += comp.v;
        if (comp.v > 0 && b_clv >= 0.65) cvd_streak_1m = (cvd_streak_1m > 0) ? cvd_streak_1m + 1 : 1;
        else if (comp.v > 0 && b_clv <= 0.35) cvd_streak_1m = (cvd_streak_1m < 0) ? cvd_streak_1m - 1 : -1;
        else cvd_streak_1m = 0;
    }
    double live_delta = 0.0;
    i64 live_vol = 0;
    if (!s.bar_1m_live.corrupted) {
        const Bar1& lb = s.bar_1m_live;
        live_delta = (double)lb.v * (2.0 * clv_f(lb.h, lb.l, lb.c, ltp) - 1.0);
        live_vol = lb.v;
    }
    double cvd_live = committed_cvd + live_delta;
    i64 tracked_vol = committed_cvd_vol + live_vol;
    double cvd_day_ratio = !is_index
        ? pyround(pmax(-1.0, pmin(1.0, cvd_live / (double)std::max<i64>(1, tracked_vol))), 3) : 0.0;

    if (!cvd_hist.empty() && cvd_hist.back().ts == sec_ts) cvd_hist.back() = CvdPt{sec_ts, cvd_live, ltp};
    else cvd_hist.push_back(CvdPt{sec_ts, cvd_live, ltp});
    i64 cutoff = sec_ts - PRUNE_SEC;
    while (cvd_hist.size() > 1 && cvd_hist[1].ts < cutoff) cvd_hist.pop_front();

    i64 t_5m = sec_ts - WIN_5M, t_15m = sec_ts - WIN_15M;
    Opt cvd_5m_ref, cvd_15m_ref;
    bool he_min = false, he_max = false, hr_min = false, hr_max = false;
    double e_min_p = 0, e_min_cvd = 0, e_max_p = 0, e_max_cvd = 0;
    double r_min_p = 0, r_min_cvd = 0, r_max_p = 0, r_max_cvd = 0;
    i64 r_min_ts = 0, r_max_ts = 0;
    bool check_div = s.is_15m_clean && !is_index;

    for (const CvdPt& e : cvd_hist) {
        if (e.ts <= t_15m) cvd_15m_ref = Opt(e.cvd);
        if (e.ts <= t_5m) {
            cvd_5m_ref = Opt(e.cvd);
            if (check_div && e.ts >= t_15m) {
                if (!he_min || e.p < e_min_p) { e_min_p = e.p; e_min_cvd = e.cvd; he_min = true; }
                if (!he_max || e.p > e_max_p) { e_max_p = e.p; e_max_cvd = e.cvd; he_max = true; }
            }
        } else if (check_div) {
            if (!hr_min || e.p <= r_min_p) { r_min_p = e.p; r_min_cvd = e.cvd; r_min_ts = e.ts; hr_min = true; }
            if (!hr_max || e.p >= r_max_p) { r_max_p = e.p; r_max_cvd = e.cvd; r_max_ts = e.ts; hr_max = true; }
        }
    }

    int slope_5m = S_FLAT;
    if (s.is_5m_clean && c5.v > 0) {
        double ref5 = cvd_5m_ref.has ? cvd_5m_ref.v : cvd_hist.front().cvd;
        double th5 = pmax(1.0, (double)c5.v * 0.08);
        double d5 = cvd_live - ref5;
        slope_5m = d5 >= th5 ? S_UP : (d5 <= -th5 ? S_DOWN : S_FLAT);
    }
    int slope_15m = S_FLAT;
    if (s.is_15m_clean && c15.v > 0) {
        double ref15 = cvd_15m_ref.has ? cvd_15m_ref.v : cvd_hist.front().cvd;
        double th15 = pmax(1.0, (double)c15.v * 0.08);
        double d15 = cvd_live - ref15;
        slope_15m = d15 >= th15 ? S_UP : (d15 <= -th15 ? S_DOWN : S_FLAT);
    }

    int cvd_div = D_NONE;
    if (check_div && c15.v > 0 && he_min && hr_min && (c15.h - c15.l) >= pmax(0.05, ltp * 0.001)) {
        double div_th = pmax(1.0, (double)c15.v * 0.05);
        double rng15 = c15.h - c15.l;
        bool bull_ok = r_min_p <= e_min_p && (r_min_cvd - e_min_cvd) >= div_th && cvd_live > r_min_cvd &&
                       clv_1m >= 0.55 && ltp <= c15.l + 0.55 * rng15;
        bool bear_ok = r_max_p >= e_max_p && (e_max_cvd - r_max_cvd) >= div_th && cvd_live < r_max_cvd &&
                       clv_1m <= 0.45 && ltp >= c15.l + 0.45 * rng15;
        if (bull_ok && bear_ok) cvd_div = (r_min_ts >= r_max_ts) ? D_BULL : D_BEAR;
        else if (bull_ok) cvd_div = D_BULL;
        else if (bear_ok) cvd_div = D_BEAR;
    }

    double atp_gap_atr = (atp > 0 && atr > 0) ? pyround((ltp - atp) / atr, 2) : 0.0;
    const Opt &a5 = s.atp_5m_ago, &a15 = s.atp_15m_ago;
    double atp_slope_5m = (atp > 0 && a5.has && a5.v != 0.0 && a5.v > 0) ? pyround(((atp - a5.v) / a5.v) * 100.0, 3) : 0.0;
    double atp_slope_15m =
        (atp > 0 && a15.has && a15.v != 0.0 && a15.v > 0) ? pyround(((atp - a15.v) / a15.v) * 100.0, 3) : 0.0;

    int atp_reclaim = R_NONE;
    if (atp > 0) {
        double tol = pmax(0.02, atr * 0.05);
        if ((ltp - atp) >= tol) {
            if (last_below_atp_ts > 0 && (sec_ts - last_below_atp_ts) <= WIN_5M) atp_reclaim = R_BULL;
            last_above_atp_ts = sec_ts;
        } else if ((atp - ltp) >= tol) {
            if (last_above_atp_ts > 0 && (sec_ts - last_above_atp_ts) <= WIN_5M) atp_reclaim = R_BEAR;
            last_below_atp_ts = sec_ts;
        }
    }

    double rvwap = s.rvwap_15m;
    if (!rvwap_hist.empty() && rvwap_hist.back().ts == sec_ts) rvwap_hist.back() = TsVal{sec_ts, rvwap};
    else rvwap_hist.push_back(TsVal{sec_ts, rvwap});
    i64 rv_cut = sec_ts - (WIN_5M + 10);
    while (rvwap_hist.size() > 1 && rvwap_hist[1].ts < rv_cut) rvwap_hist.pop_front();
    int rvwap_dir = S_FLAT;
    i64 age = sec_ts - rvwap_hist.front().ts;
    if (60 <= age && age <= WIN_15M) {
        double ref_rv = rvwap_hist.front().v;
        double rv_th = pmax(0.02, ltp * 0.0003);
        if ((rvwap - ref_rv) >= rv_th) rvwap_dir = S_UP;
        else if ((ref_rv - rvwap) >= rv_th) rvwap_dir = S_DOWN;
    }

    if (is_index) r.basis_status = B_CASH_ONLY;
    else calc_basis(ts, sec_ts, ltp, r);
    calc_oi(ts, is_index, r);

    r.clv_1m = clv_1m; r.clv_5m = clv_5m; r.clv_15m = clv_15m;
    r.buy_pressure_pct_5m = buy_pct_5m;
    r.proxy_cvd_live = pyround(cvd_live, 1);
    r.slope_5m = slope_5m; r.slope_15m = slope_15m;
    r.cvd_day_ratio = cvd_day_ratio;
    r.cvd_div = cvd_div;
    r.cvd_streak_1m = cvd_streak_1m;
    r.atp_gap_atr = atp_gap_atr; r.atp_slope_5m = atp_slope_5m; r.atp_slope_15m = atp_slope_15m;
    r.atp_reclaim = atp_reclaim;
    r.rvwap_15m = rvwap; r.rvwap_dir = rvwap_dir;
}

class PressureEngine {
public:
    explicit PressureEngine(const std::unordered_set<std::string>& fno) : fno_(fno) {}
    PressureState& state(const std::string& sym, int sym_id) {
        if ((int)by_id_.size() <= sym_id) by_id_.resize(sym_id + 1, nullptr);
        PressureState* st = by_id_[sym_id];
        if (!st) {
            order_.emplace_back(new PressureState());
            st = order_.back().get();
            st->symbol = sym;
            st->has_fut = fno_.count(sym) > 0;
            by_id_[sym_id] = st;
        }
        return *st;
    }
    void on_reconnect(double gap_sec) { for (auto& s : order_) s->on_reconnect(gap_sec); }

private:
    std::unordered_set<std::string> fno_;
    std::vector<std::unique_ptr<PressureState>> order_;
    std::vector<PressureState*> by_id_;
};
