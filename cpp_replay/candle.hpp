// Port of candle_engine.py (same order of float operations, same None handling).
#pragma once
#include <deque>
#include <unordered_map>
#include <memory>
#include "common.hpp"

static const i64 WIN_1M = 60, WIN_5M = 300, WIN_10M = 600, WIN_15M = 900, PRUNE_SEC = 905;
static const double GAP_RESET_SEC = 15;

struct Bucket { i64 ts; double o, h, l, c; i64 vol, dv; double atp, bid, ask; };
struct Ohlcv { double o = 0, h = 0, l = 0, c = 0; i64 v = 0; bool ready = false; };
struct Seg { double o = 0, h = 0, l = 0, c = 0; i64 v = 0; double rvol = 0; };
struct Bar1 { double o = 0, h = 0, l = 0, c = 0; i64 v = 0; bool corrupted = false; };

struct Snap {
    int sym_id = -1;
    const std::string* symbol = nullptr;
    bool is_nifty = false;
    double ts = 0, ltp = 0, atp = 0, bid = 0, ask = 0;
    i64 cum_vol = 0;
    double day_high = 0, day_low = 0, prev_close = 0, day_chg_pct = 0;
    Ohlcv c1m, c5m, c15m;
    Seg seg1, seg2, seg3;
    double rvol_5m = 0, atr = 0;
    bool is_5m_clean = false, is_15m_clean = false;
    Bar1 bar_1m_live;
    bool has_completed = false;
    Bar1 bar_1m_completed;
    double rvwap_15m = 0;
    Opt atp_5m_ago, atp_15m_ago;
};

inline Ohlcv empty_ohlcv(double p) { Ohlcv b; b.o = b.h = b.l = b.c = p; return b; }

inline bool is_opening_5m_slot(i64 slot) {
    i64 s = (slot * 300 + 19800) % 86400;
    return (s / 3600) == 9 && ((s % 3600) / 60) == 15;
}

// Python float floor division (CPython float_floor_div algorithm), then int()
inline i64 py_floordiv(double vx, double wx) {
    double mod = std::fmod(vx, wx);
    double div = (vx - mod) / wx;
    if (mod != 0.0 && ((wx < 0) != (mod < 0))) div -= 1.0;
    double fl;
    if (div != 0.0) {
        fl = std::floor(div);
        if (div - fl > 0.5) fl += 1.0;
    } else {
        fl = 0.0;
    }
    return (i64)fl;
}

struct StockBuffer {
    std::string symbol;
    int sym_id = -1;
    bool is_index = false, is_nifty = false;
    std::deque<Bucket> buf;
    bool has_clean = false;
    i64 clean_since_ts = 0;
    bool needs_reanchor = true;
    i64 last_cum_vol = 0, last_emit_sec = -1;
    double prev_close = 0, day_high = 0, day_low = 0;
    double atr = 0, vol_5m_seed = 1.0;
    std::vector<i64> completed_5m_vols;
    double prev_5m_close = 0;
    bool has_prev_5m_slot = false;
    i64 prev_5m_slot = 0;
    bool has_bar_1m = false, has_bar_5m = false;
    i64 bar_1m_slot = 0, bar_5m_slot = 0;
    Bar1 bar_1m, bar_5m;
    i64 corrupt_1m_until = -1, corrupt_5m_until = -1;
    bool guard_reanchor = false;

    StockBuffer(const std::string& sym, int id, bool idx, const Eod& eod, bool has_start, double start_ts)
        : symbol(sym), sym_id(id), is_index(idx) {
        is_nifty = (sym == "NIFTY 50");
        prev_close = eod.prev_close;
        atr = eod.atr_seed;
        vol_5m_seed = pmax(1.0, eod.vol_5m_seed);
        if (has_start) {
            i64 s = (i64)start_ts;
            if (s % 60 > 10) corrupt_1m_until = s / 60;
            if (s % 300 > 15) corrupt_5m_until = s / 300;
            guard_reanchor = (s % 60 > 10) || (s % 300 > 15);
        }
    }

    void mark_reconnect(double reconnect_ts, double gap_sec) {
        if (gap_sec <= GAP_RESET_SEC) return;
        double disconnect_ts = reconnect_ts - gap_sec;
        buf.clear();
        needs_reanchor = true;
        guard_reanchor = true;
        has_clean = false;
        corrupt_1m_until = std::max(corrupt_1m_until, py_floordiv(reconnect_ts, 60));
        corrupt_5m_until = std::max(corrupt_5m_until, py_floordiv(reconnect_ts, 300));
        if (has_bar_1m && bar_1m_slot >= py_floordiv(disconnect_ts, 60)) bar_1m.corrupted = true;
        if (has_bar_5m && bar_5m_slot >= py_floordiv(disconnect_ts, 300)) bar_5m.corrupted = true;
    }

    double median_5m_vol() const {
        size_t n = completed_5m_vols.size();
        if (n >= 3 || n > 0) {
            std::vector<double> v(completed_5m_vols.begin(), completed_5m_vols.end());
            if (n < 3) v.push_back(vol_5m_seed);
            return pmax(1.0, py_median(v));
        }
        return vol_5m_seed;
    }

    void finalize_5m_bar(i64 slot, const Bar1& bar) {
        if (!bar.corrupted && bar.h > 0) {
            double tr = bar.h - bar.l;
            if (prev_5m_close > 0 && has_prev_5m_slot && prev_5m_slot == slot - 1)
                tr = pmax3(tr, std::fabs(bar.h - prev_5m_close), std::fabs(bar.l - prev_5m_close));
            if (atr <= 0) atr = tr;
            else atr = ((atr * 13.0) + tr) / 14.0;
            if (!is_index && bar.v > 0 && !is_opening_5m_slot(slot)) completed_5m_vols.push_back(bar.v);
        }
        if (bar.c > 0) {
            prev_5m_close = bar.c;
            prev_5m_slot = slot;
            has_prev_5m_slot = true;
        }
    }

    static Bar1 new_bar(double ltp, i64 dv, bool corrupted) {
        Bar1 b; b.o = b.h = b.l = b.c = ltp; b.v = dv; b.corrupted = corrupted; return b;
    }

    // returns true when a 1m bar completed (copied into out)
    bool update_clock_bars(i64 sec_ts, double ltp, i64 dv, Bar1& out) {
        i64 slot_1m = sec_ts / 60;
        bool completed = false;
        if (!has_bar_1m) {
            has_bar_1m = true; bar_1m_slot = slot_1m;
            bar_1m = new_bar(ltp, dv, slot_1m <= corrupt_1m_until);
        } else if (slot_1m > bar_1m_slot) {
            out = bar_1m; completed = true;
            bar_1m_slot = slot_1m;
            bar_1m = new_bar(ltp, dv, slot_1m <= corrupt_1m_until);
        } else if (slot_1m == bar_1m_slot) {
            if (ltp > bar_1m.h) bar_1m.h = ltp;
            if (ltp < bar_1m.l) bar_1m.l = ltp;
            bar_1m.c = ltp; bar_1m.v += dv;
        }

        i64 slot_5m = sec_ts / 300;
        if (!has_bar_5m) {
            has_bar_5m = true; bar_5m_slot = slot_5m;
            bar_5m = new_bar(ltp, dv, slot_5m <= corrupt_5m_until);
        } else if (slot_5m > bar_5m_slot) {
            finalize_5m_bar(bar_5m_slot, bar_5m);
            bar_5m_slot = slot_5m;
            bar_5m = new_bar(ltp, dv, slot_5m <= corrupt_5m_until);
        } else if (slot_5m == bar_5m_slot) {
            if (ltp > bar_5m.h) bar_5m.h = ltp;
            if (ltp < bar_5m.l) bar_5m.l = ltp;
            bar_5m.c = ltp; bar_5m.v += dv;
        }
        return completed;
    }

    bool on_tick(const Tick& t, Snap& out);
    void build_snapshot(double ts, i64 now, double ltp, i64 cum_vol, double atp, double bid, double ask,
                        bool has_comp, const Bar1& comp, Snap& s);
};

inline bool StockBuffer::on_tick(const Tick& t, Snap& out) {
    double ts = t.ts;
    i64 sec_ts = (i64)ts;
    double ltp = t.ltp;
    if (ltp <= 0) return false;
    if (!buf.empty() && sec_ts < buf.back().ts) return false;

    i64 cum_vol = is_index ? 0 : t.cum_vol;
    double atp = is_index ? 0.0 : t.atp;
    double bid = is_index ? 0.0 : t.bid;
    double ask = is_index ? 0.0 : t.ask;

    if (t.prev_close != 0.0) prev_close = t.prev_close;
    double dh = t.day_high, dl = t.day_low;
    day_high = (day_high != 0.0) ? pmax3(day_high, dh, ltp) : pmax(dh, ltp);
    if (day_low != 0.0 && dl > 0) day_low = pmin3(day_low, dl, ltp);
    else if (day_low != 0.0) day_low = pmin(day_low, ltp);
    else day_low = (dl > 0) ? pmin(dl, ltp) : ltp;

    if (atr <= 0) atr = pmax(ltp * 0.003, 0.05);

    i64 dv;
    if (needs_reanchor) {
        dv = 0;
        last_cum_vol = cum_vol;
        clean_since_ts = sec_ts; has_clean = true;
        needs_reanchor = false;
        if (guard_reanchor) {
            guard_reanchor = false;
            if (sec_ts % 60 > 10) corrupt_1m_until = std::max(corrupt_1m_until, sec_ts / 60);
            if (sec_ts % 300 > 15) corrupt_5m_until = std::max(corrupt_5m_until, sec_ts / 300);
        }
    } else {
        dv = std::max<i64>(0, cum_vol - last_cum_vol);
        if (cum_vol > last_cum_vol) last_cum_vol = cum_vol;
    }

    if (!buf.empty() && buf.back().ts == sec_ts) {
        Bucket& b = buf.back();
        if (ltp > b.h) b.h = ltp;
        if (ltp < b.l) b.l = ltp;
        b.c = ltp;
        if (cum_vol > b.vol) b.vol = cum_vol;
        b.dv += dv;
        if (atp > 0) b.atp = atp;
        b.bid = bid;
        b.ask = ask;
    } else {
        buf.push_back(Bucket{sec_ts, ltp, ltp, ltp, ltp, cum_vol, dv, atp, bid, ask});
    }
    i64 cutoff = sec_ts - PRUNE_SEC;
    while (buf.size() > 1 && buf[1].ts < cutoff) buf.pop_front();

    Bar1 comp;
    bool has_comp = update_clock_bars(sec_ts, ltp, dv, comp);
    if (sec_ts == last_emit_sec && !has_comp) return false;
    last_emit_sec = sec_ts;
    build_snapshot(ts, sec_ts, ltp, cum_vol, atp, bid, ask, has_comp, comp, out);
    return true;
}

struct OptP { bool has = false; double v = 0; };  // running "None or value" helper
inline void upd_max(OptP& o, double x) { if (!o.has || x > o.v) { o.v = x; o.has = true; } }
inline void upd_min(OptP& o, double x) { if (!o.has || x < o.v) { o.v = x; o.has = true; } }

inline void StockBuffer::build_snapshot(double ts, i64 now, double ltp, i64 cum_vol, double atp, double bid,
                                        double ask, bool has_comp, const Bar1& comp, Snap& s) {
    i64 t_1m = now - WIN_1M, t_5m = now - WIN_5M, t_10m = now - WIN_10M, t_15m = now - WIN_15M;
    bool ho1 = false, ho5 = false, ho15 = false, hs2 = false, hs1 = false;
    double o1 = 0, o5 = 0, o15 = 0, s2_o = 0, s1_o = 0;
    OptP h1, l1, h5, l5, h15, l15, s2_h, s2_l, s1_h, s1_l;
    bool hs2c = false, hs1c = false;
    double s2_c = 0, s1_c = 0;
    bool hb1 = false, hb5 = false, hb10 = false, hb15 = false;
    i64 base_v1 = 0, base_v5 = 0, base_v10 = 0, base_v15 = 0;
    double anc_p1 = 0, anc_p5 = 0, anc_p15 = 0;
    Opt atp_5m_ago, atp_15m_ago;
    double rvwap_pv = 0.0;
    i64 rvwap_v = 0;

    for (auto it = buf.rbegin(); it != buf.rend(); ++it) {
        const Bucket& b = *it;
        i64 bts = b.ts;
        if (bts > t_1m) { o1 = b.o; ho1 = true; upd_max(h1, b.h); upd_min(l1, b.l); }
        if (bts > t_5m) {
            o5 = b.o; ho5 = true; upd_max(h5, b.h); upd_min(l5, b.l);
        } else if (bts > t_10m) {
            if (!hs2c) { s2_c = b.c; hs2c = true; }
            s2_o = b.o; hs2 = true; upd_max(s2_h, b.h); upd_min(s2_l, b.l);
        } else if (bts > t_15m) {
            if (!hs1c) { s1_c = b.c; hs1c = true; }
            s1_o = b.o; hs1 = true; upd_max(s1_h, b.h); upd_min(s1_l, b.l);
        }
        if (bts > t_15m) {
            o15 = b.o; ho15 = true; upd_max(h15, b.h); upd_min(l15, b.l);
            if (b.dv > 0) {
                rvwap_pv += ((b.h + b.l + b.c) / 3.0) * (double)b.dv;
                rvwap_v += b.dv;
            }
        }
        if (!hb1 && bts <= t_1m) { base_v1 = b.vol; anc_p1 = b.c; hb1 = true; }
        if (!hb5 && bts <= t_5m) {
            base_v5 = b.vol; anc_p5 = b.c; hb5 = true;
            if (b.atp > 0) atp_5m_ago = Opt(b.atp);
        }
        if (!hb10 && bts <= t_10m) { base_v10 = b.vol; hb10 = true; }
        if (!hb15 && bts <= t_15m) {
            base_v15 = b.vol; anc_p15 = b.c; hb15 = true;
            if (b.atp > 0) atp_15m_ago = Opt(b.atp);
            break;
        }
    }

    double H1 = h1.v, L1 = l1.v, H5 = h5.v, L5 = l5.v, H15 = h15.v, L15 = l15.v;
    if (ho1 && hb1) { o1 = anc_p1; H1 = pmax(H1, o1); L1 = pmin(L1, o1); }
    if (ho5 && hb5) { o5 = anc_p5; H5 = pmax(H5, o5); L5 = pmin(L5, o5); }
    if (ho15 && hb15) { o15 = anc_p15; H15 = pmax(H15, o15); L15 = pmin(L15, o15); }

    i64 earliest_vol = buf.front().vol - buf.front().dv;
    i64 bv1 = hb1 ? base_v1 : earliest_vol;
    i64 bv5 = hb5 ? base_v5 : earliest_vol;
    i64 bv10 = hb10 ? base_v10 : earliest_vol;
    i64 bv15 = hb15 ? base_v15 : earliest_vol;
    i64 v1 = std::max<i64>(0, cum_vol - bv1);
    i64 v5 = std::max<i64>(0, cum_vol - bv5);
    i64 v15 = std::max<i64>(0, cum_vol - bv15);
    i64 s2_v = std::max<i64>(0, bv5 - bv10);
    i64 s1_v = std::max<i64>(0, bv10 - bv15);

    i64 clean_span = has_clean ? (now - clean_since_ts) : 0;
    bool is_1m_ready = clean_span >= WIN_1M && ho1;
    bool is_5m_clean = clean_span >= WIN_5M && ho5;
    bool is_15m_clean = clean_span >= WIN_15M && ho15;

    s.c1m = ho1 ? Ohlcv{o1, H1, L1, ltp, v1, is_1m_ready} : empty_ohlcv(ltp);
    s.c5m = ho5 ? Ohlcv{o5, H5, L5, ltp, v5, is_5m_clean} : empty_ohlcv(ltp);
    s.c15m = ho15 ? Ohlcv{o15, H15, L15, ltp, v15, is_15m_clean} : empty_ohlcv(ltp);

    double med_v = median_5m_vol();
    double rvol_5m = is_index ? 0.0 : pyround((double)v5 / med_v, 2);
    double s2_rvol = is_index ? 0.0 : pyround((double)s2_v / med_v, 2);
    double s1_rvol = is_index ? 0.0 : pyround((double)s1_v / med_v, 2);

    double fallback_p = ho5 ? o5 : ltp;
    s.seg3 = Seg{s.c5m.o, s.c5m.h, s.c5m.l, s.c5m.c, v5, rvol_5m};
    s.seg2 = hs2 ? Seg{s2_o, s2_h.v, s2_l.v, s2_c, s2_v, s2_rvol}
                 : Seg{fallback_p, fallback_p, fallback_p, fallback_p, s2_v, s2_rvol};
    double fb1 = hs2 ? s2_o : fallback_p;
    s.seg1 = hs1 ? Seg{s1_o, s1_h.v, s1_l.v, s1_c, s1_v, s1_rvol}
                 : Seg{fb1, fb1, fb1, fb1, s1_v, s1_rvol};

    s.atr = pyround(pmax3(atr, ltp * 0.0015, 0.05), 2);
    s.rvwap_15m = (rvwap_v > 0) ? pyround(rvwap_pv / (double)rvwap_v, 2) : (atp > 0 ? atp : ltp);
    s.day_chg_pct = (prev_close > 0) ? pyround(((ltp - prev_close) / prev_close) * 100.0, 2) : 0.0;

    s.sym_id = sym_id;
    s.symbol = &symbol;
    s.is_nifty = is_nifty;
    s.ts = ts; s.ltp = ltp; s.atp = atp; s.bid = bid; s.ask = ask; s.cum_vol = cum_vol;
    s.day_high = day_high; s.day_low = day_low; s.prev_close = prev_close;
    s.rvol_5m = rvol_5m;
    s.is_5m_clean = is_5m_clean; s.is_15m_clean = is_15m_clean;
    if (has_bar_1m) s.bar_1m_live = bar_1m;
    else { s.bar_1m_live = Bar1(); s.bar_1m_live.o = s.bar_1m_live.h = s.bar_1m_live.l = s.bar_1m_live.c = ltp; }
    s.has_completed = has_comp;
    if (has_comp) s.bar_1m_completed = comp;
    s.atp_5m_ago = atp_5m_ago;
    s.atp_15m_ago = atp_15m_ago;
}

class CandleEngine {
public:
    explicit CandleEngine(const std::unordered_map<std::string, Eod>* eod) : eod_(eod) {}

    void on_reconnect(double ts, double gap_sec) {
        if (gap_sec > GAP_RESET_SEC) { start_ts_ = ts; has_start_ = true; }
        for (auto& b : order_) b->mark_reconnect(ts, gap_sec);
    }

    // CASH / INDEX ticks only. Returns true when a snapshot was produced.
    bool on_tick(const Tick& t, int sym_id, Snap& out) {
        if (!has_start_) { start_ts_ = t.ts; has_start_ = true; }
        if ((int)by_id_.size() <= sym_id) by_id_.resize(sym_id + 1, nullptr);
        StockBuffer* b = by_id_[sym_id];
        if (!b) {
            static const Eod neutral;
            auto it = eod_->find(t.symbol);
            const Eod& e = (it == eod_->end()) ? neutral : it->second;
            order_.emplace_back(new StockBuffer(t.symbol, sym_id, t.seg == 1, e, has_start_, start_ts_));
            b = order_.back().get();
            by_id_[sym_id] = b;
        }
        return b->on_tick(t, out);
    }

private:
    const std::unordered_map<std::string, Eod>* eod_;
    std::vector<std::unique_ptr<StockBuffer>> order_;
    std::vector<StockBuffer*> by_id_;
    bool has_start_ = false;
    double start_ts_ = 0;
};
