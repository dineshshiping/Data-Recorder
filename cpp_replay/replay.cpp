// C++ REPLAY of main.py --mode REPLAY (max speed). Engines: candle.hpp, pressure.hpp, pattern.hpp, sniper.hpp
//   replay_bin PLAN.tsv [--watch] [--trace FILE]
#include <sqlite3.h>
#include <chrono>
#include <fstream>
#include <iostream>
#include <map>
#include <set>
#include <sstream>
#include "sniper.hpp"

struct Plan {
    std::map<std::string, std::string> cfg;
    std::unordered_map<std::string, Eod> eod;
    std::string get(const std::string& k) const { auto it = cfg.find(k); return it == cfg.end() ? "" : it->second; }
    double num(const std::string& k) const { return std::strtod(get(k).c_str(), nullptr); }
};

static std::vector<std::string> split(const std::string& s, char sep) {
    std::vector<std::string> out;
    std::string cur;
    std::istringstream ss(s);
    while (std::getline(ss, cur, sep)) out.push_back(cur);
    return out;
}

static bool load_plan(const char* path, Plan& pl) {
    std::ifstream f(path);
    if (!f) return false;
    std::string line;
    while (std::getline(f, line)) {
        auto v = split(line, '\t');
        if (v.size() >= 2 && v[0] == "CFG") pl.cfg[v[1]] = v.size() > 2 ? v[2] : "";
        else if (v.size() >= 9 && v[0] == "EOD") {
            Eod e;
            e.prev_high = std::strtod(v[2].c_str(), nullptr);
            e.prev_low = std::strtod(v[3].c_str(), nullptr);
            e.prev_close = std::strtod(v[4].c_str(), nullptr);
            e.atr_seed = std::strtod(v[5].c_str(), nullptr);
            e.vol_5m_seed = std::strtod(v[6].c_str(), nullptr);
            e.deliv_qty_ratio = std::strtod(v[7].c_str(), nullptr);
            e.eod_tag = v[8];
            e.found = true;
            pl.eod[v[1]] = e;
        }
    }
    return true;
}

// notifier.format_alert()
static std::string format_alert(const Alert& a) {
    std::string d = a.is_buy ? "BUY" : "SELL";
    std::string oi_txt = a.oi_change_15m_pct.has
        ? fmtf("%+.2f", a.oi_change_15m_pct.v) + "% (" + regime_s(a.oi_regime) + ")"
        : std::string("N/A (") + mode_s(a.data_mode) + ")";
    std::string basis_txt = a.basis_change_15m_pct.has ? fmtf("%+.3f", a.basis_change_15m_pct.v) + "%" : "N/A";
    std::ostringstream o;
    o << (a.is_buy ? "🟢" : "🔴") << " A+ " << d << " SIGNAL | " << a.symbol << " (NSE Cash)\n"
      << "━━━━━━━━━━━━━━━━━━━━\n"
      << "📊 Score: " << fmtf("%.0f", a.score) << "/100 | Setup: " << ptype_s(a.ptype) << "\n"
      << "⏰ Time: " << ist_hms(a.ts) << " IST | Quota: " << a.quota_used << "/" << a.quota_max << "\n\n"
      << "💰 Trade Plan (ATR: ₹" << fmtf("%.2f", a.atr) << "):\n"
      << "• Entry Zone: ₹" << fmtf("%.2f", a.entry_low) << " – ₹" << fmtf("%.2f", a.entry_high) << "\n"
      << "• Stop-Loss:  ₹" << fmtf("%.2f", a.stop_loss) << " (Risk: " << fmtf("%.2f", a.risk_pct) << "%)\n"
      << "• Target 1:   ₹" << fmtf("%.2f", a.target_1) << " (1:2 RR)\n"
      << "• Target 2:   ₹" << fmtf("%.2f", a.target_2) << " (1:3 RR)\n\n"
      << "🔍 Pressure & Confirmation:\n"
      << "• CLV (5m): " << fmtf("%.1f", a.clv_pct) << "% " << (a.is_buy ? "Buy" : "Sell") << " | RVOL: "
      << fmtf("%.2f", a.rvol_5m) << "x\n"
      << "• Exchange ATP: " << fmtf("%+.2f", a.atp_gap_atr) << " ATR (" << a.atp_dir << ")\n"
      << "• Futures 15m OI: " << oi_txt << "\n"
      << "• Intraday Basis: " << basis_txt << " | Proxy-CVD: " << slope_s(a.cvd_dir) << "\n"
      << "• Pre-Market EOD: " << a.eod_tag << " (" << fmtf("%.2f", a.eod_deliv_ratio) << "x Deliv)";
    if (!a.obstacle_note.empty()) o << "\n\n\u26A0\uFE0F Note: " << a.obstacle_note;  // same bytes as notifier.py
    return o.str();
}

// one line per alert, every field (compare.py writes the same line from the Python alert dict)
static std::string alert_line(const Alert& a) {
    std::ostringstream o;
    o << "A|" << g17(a.ts) << "|" << a.symbol << "|" << (a.is_buy ? "BUY" : "SELL") << "|" << ptype_s(a.ptype) << "|"
      << g17(a.score) << "|" << g17(a.bd.clv_rvol) << "|" << g17(a.bd.atp) << "|" << g17(a.bd.oi_basis) << "|"
      << g17(a.bd.cvd) << "|" << g17(a.bd.rs_pattern) << "|" << g17(a.bd.eod) << "|" << g17(a.bd.live_scaled) << "|"
      << a.quota_used << "|" << a.quota_max << "|" << g17(a.entry_low) << "|" << g17(a.entry_high) << "|"
      << g17(a.stop_loss) << "|" << g17(a.risk_pct) << "|" << g17(a.target_1) << "|" << g17(a.target_2) << "|"
      << g17(a.atr) << "|" << g17(a.clv_pct) << "|" << g17(a.rvol_5m) << "|" << g17(a.atp_gap_atr) << "|"
      << a.atp_dir << "|" << g17o(a.oi_change_15m_pct) << "|" << regime_s(a.oi_regime) << "|"
      << g17o(a.basis_change_15m_pct) << "|" << slope_s(a.cvd_dir) << "|" << a.eod_tag << "|"
      << g17(a.eod_deliv_ratio) << "|" << mode_s(a.data_mode) << "|" << a.obstacle_note;
    return o.str();
}

struct Latest { bool seen = false, is_nifty = false; double day_chg = 0, atp = 0, ltp = 0; int regime = G_NEUTRAL; };

static void print_pulse(double ts, const NiftyState& n, const std::vector<Latest>& latest, const SniperFilter& sn,
                        int quota_max, i64 ticks_win, double wall_sec) {
    int adv = 0, dec = 0, abv = 0, blw = 0, lb = 0, sb = 0, sc = 0, lu = 0;
    for (const Latest& l : latest) {
        if (!l.seen || l.is_nifty) continue;
        if (l.day_chg > 0) adv++;
        else if (l.day_chg < 0) dec++;
        if (l.atp > 0) { if (l.ltp >= l.atp) abv++; else blw++; }
        if (l.regime == G_LONG_BUILDUP) lb++;
        else if (l.regime == G_SHORT_BUILDUP) sb++;
        else if (l.regime == G_SHORT_COVERING) sc++;
        else if (l.regime == G_LONG_UNWINDING) lu++;
    }
    i64 rej = 0;
    for (auto& kv : sn.rejects) rej += kv.second;
    int up_m = (int)(wall_sec / 60);
    double tps = (double)ticks_win / pmax(1.0, pmin(900.0, wall_sec));
    std::printf(
        "\n═══════════════════════════════════════════════════════════\n"
        "📡 NIFTY 200 MARKET PULSE | %s IST | REPLAY\n"
        "═══════════════════════════════════════════════════════════\n"
        "• Nifty 50:     %s (%+.2f%%) | 15m: %s (%+.2f%%)\n"
        "• Breadth:      %d Adv | %d Dec | Ratio: %.2f\n"
        "• ATP Control:  %d Above ATP | %d Below ATP\n"
        "• Futures OI:   %d Long BU | %d Short BU | %d Short Cov | %d Long Unw\n"
        "• Sniper State: Alerts %d/%d | Pending(20s): %d | Rej: %lld\n"
        "• Health:       ~%.0f ticks/s | Queue: 0 | Uptime: %dh %dm\n"
        "═══════════════════════════════════════════════════════════\n",
        ist_hms(ts).c_str(), fmt_comma2(n.ltp).c_str(), n.day_chg_pct, n.trend.c_str(), n.chg_15m_pct, adv, dec,
        (double)adv / std::max(1, dec), abv, blw, lb, sb, sc, lu, sn.alerts_sent, quota_max, (int)sn.pending.size(),
        rej, tps, up_m / 60, up_m % 60);
}

static void update_nifty(const Snap& s, NiftyState& n) {
    const Ohlcv* bar = nullptr;
    if (s.c15m.ready && s.c15m.o > 0) bar = &s.c15m;
    else if (s.c5m.ready && s.c5m.o > 0) bar = &s.c5m;
    double chg = bar ? ((bar->c - bar->o) / bar->o) * 100.0 : 0.0;
    n.trend = chg >= 0.10 ? "BULLISH" : (chg <= -0.10 ? "BEARISH" : "SIDEWAYS");
    n.ltp = s.ltp;
    n.day_chg_pct = s.day_chg_pct;
    n.chg_15m_pct = pyround(chg, 2);
    n.ready = bar != nullptr;
}

static long rss_mb() {
    std::ifstream f("/proc/self/status");
    std::string line;
    while (std::getline(f, line))
        if (line.rfind("VmRSS:", 0) == 0) return std::strtol(line.c_str() + 6, nullptr, 10) / 1024;
    return -1;
}

static std::string py_dict(const std::vector<std::pair<std::string, i64>>& r) {
    std::string s = "{";
    for (size_t i = 0; i < r.size(); ++i) {
        if (i) s += ", ";
        s += "'" + r[i].first + "': " + std::to_string(r[i].second);
    }
    return s + "}";
}

static SniperCfg make_cfg(const Plan& pl) {
    SniperCfg c;
    c.start_hhmm = (int)pl.num("START_HHMM"); c.end_hhmm = (int)pl.num("END_HHMM");
    c.base_min = pl.num("BASE_MIN_SCORE"); c.tight_min = pl.num("TIGHT_MIN_SCORE");
    c.tighten_after = (int)pl.num("TIGHTEN_AFTER"); c.daily_max = (int)pl.num("DAILY_MAX_ALERTS");
    c.hold_sec = pl.num("HOLD_CONFIRM_SEC"); c.hyst = pl.num("HYSTERESIS_PTS");
    c.cd_same = pl.num("COOLDOWN_SAME_SEC"); c.cd_opp = pl.num("COOLDOWN_OPP_SEC");
    c.max_spread = pl.num("MAX_SPREAD_PCT"); c.min_risk_pct = pl.num("MIN_RISK_PCT");
    c.max_risk_pct = pl.num("MAX_RISK_PCT"); c.max_atp_ext = pl.num("MAX_ATP_EXT_ATR");
    c.runaway = pl.num("RUNAWAY_ATP_ATR"); c.max_day_chg = pl.num("MAX_DAY_CHG_PCT");
    c.burst_win = pl.num("BURST_WINDOW_SEC"); c.burst_max = (int)pl.num("BURST_MAX_ALERTS");
    c.max_pending = (int)pl.num("MAX_PENDING_SLOTS"); c.abort_cd_sec = pl.num("ABORT_COOLDOWN_SEC");
    return c;
}

static int seg_code(const unsigned char* s) {
    if (!s) return 3;
    std::string v(reinterpret_cast<const char*>(s));
    return v == "CASH" ? 0 : (v == "INDEX" ? 1 : (v == "FUT" ? 2 : 3));
}

int main(int argc, char** argv) {
    if (argc < 2) { std::fprintf(stderr, "usage: replay_bin PLAN.tsv [--watch] [--trace FILE]\n"); return 2; }
    bool watch = false;
    const char* trace_path = nullptr;
    for (int i = 2; i < argc; ++i) {
        std::string a = argv[i];
        if (a == "--watch") watch = true;
        else if (a == "--trace" && i + 1 < argc) trace_path = argv[++i];
    }
    Plan pl;
    if (!load_plan(argv[1], pl)) { std::fprintf(stderr, "cannot read plan %s\n", argv[1]); return 2; }
    SniperCfg cfg = make_cfg(pl);
    std::string db_path = pl.get("DB");
    double zombie = pl.num("ZOMBIE_TIMEOUT_SEC");
    std::vector<std::string> sub_syms;
    if (!pl.get("SYMBOLS").empty()) sub_syms = split(pl.get("SYMBOLS"), ',');

    sqlite3* db = nullptr;
    if (sqlite3_open_v2(db_path.c_str(), &db, SQLITE_OPEN_READONLY, nullptr) != SQLITE_OK) {
        std::fprintf(stderr, "cannot open %s: %s\n", db_path.c_str(), sqlite3_errmsg(db));
        return 2;
    }
    std::unordered_set<std::string> fno;
    {
        sqlite3_stmt* st = nullptr;
        sqlite3_prepare_v2(db, "SELECT DISTINCT symbol FROM ticks WHERE segment = 'FUT'", -1, &st, nullptr);
        while (sqlite3_step(st) == SQLITE_ROW) fno.insert(reinterpret_cast<const char*>(sqlite3_column_text(st, 0)));
        sqlite3_finalize(st);
    }
    std::string sql = "SELECT ts,segment,symbol,ltp,cum_vol,atp,best_bid,best_ask,oi,prev_close,day_high,day_low FROM ticks";
    std::vector<std::string> conds;
    bool has_start = !pl.get("START_TS").empty(), has_end = !pl.get("END_TS").empty();
    if (has_start) conds.push_back("ts >= ?");
    if (has_end) conds.push_back("ts <= ?");
    if (!sub_syms.empty()) {
        std::string q = "symbol IN (";
        for (size_t i = 0; i < sub_syms.size(); ++i) q += i ? ",?" : "?";
        conds.push_back(q + ")");
    }
    for (size_t i = 0; i < conds.size(); ++i) sql += (i ? " AND " : " WHERE ") + conds[i];
    sql += " ORDER BY ts ASC, id ASC";
    sqlite3_stmt* st = nullptr;
    if (sqlite3_prepare_v2(db, sql.c_str(), -1, &st, nullptr) != SQLITE_OK) {
        std::fprintf(stderr, "SQL error: %s\n", sqlite3_errmsg(db));
        return 2;
    }
    int bi = 1;
    if (has_start) sqlite3_bind_double(st, bi++, pl.num("START_TS"));
    if (has_end) sqlite3_bind_double(st, bi++, pl.num("END_TS"));
    for (auto& s : sub_syms) sqlite3_bind_text(st, bi++, s.c_str(), -1, SQLITE_TRANSIENT);

    std::printf("[CPP_REPLAY] DB=%s | Date=%s | Speed=max (C++) | Symbols=%s\n", db_path.c_str(), pl.get("DATE").c_str(),
                sub_syms.empty() ? "ALL" : std::to_string(sub_syms.size()).c_str());
    std::fflush(stdout);
    FILE* trace = trace_path ? std::fopen(trace_path, "w") : nullptr;

    CandleEngine c_eng(&pl.eod);
    PressureEngine p_eng(fno);
    PatternDetector det(&pl.eod);
    SniperFilter sniper(&pl.eod, cfg);
    sniper.trace = trace;
    NiftyState nifty;
    std::vector<Latest> latest;
    std::unordered_map<std::string, int> sym_ids;
    std::vector<const std::string*> id_names;

    auto intern = [&](const std::string& s) -> int {
        auto it = sym_ids.find(s);
        if (it != sym_ids.end()) return it->second;
        int id = (int)sym_ids.size();
        auto ins = sym_ids.emplace(s, id).first;
        id_names.push_back(&ins->first);
        latest.emplace_back();
        return id;
    };
    auto wall = [&, t0 = std::chrono::steady_clock::now()]() {
        return std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count();
    };
    bool has_prev = false;
    double prev = 0, last_watch_wall = 0;
    i64 total = 0, ticks_since_pulse = 0, last_slot = -1, last_watch_ticks = 0;
    std::map<std::pair<std::string, std::string>, double> watch_last_rej;
    Tick t;
    Snap snap;
    Rep rep;
    Cand cand;
    Alert alert;

    while (sqlite3_step(st) == SQLITE_ROW) {
        t.ts = sqlite3_column_double(st, 0);
        t.seg = seg_code(sqlite3_column_text(st, 1));
        const unsigned char* sy = sqlite3_column_text(st, 2);
        t.symbol = sy ? reinterpret_cast<const char*>(sy) : "";
        t.ltp = sqlite3_column_double(st, 3);
        t.cum_vol = sqlite3_column_int64(st, 4);
        t.atp = sqlite3_column_double(st, 5);
        t.bid = sqlite3_column_double(st, 6);
        t.ask = sqlite3_column_double(st, 7);
        t.oi = sqlite3_column_int64(st, 8);
        t.prev_close = sqlite3_column_double(st, 9);
        t.day_high = sqlite3_column_double(st, 10);
        t.day_low = sqlite3_column_double(st, 11);

        double gap = has_prev ? (t.ts - prev) : 0.0;
        if (sub_syms.empty() && gap > zombie) {
            sniper.on_disconnect();
            std::printf("[FEED] DISCONNECT at %s\n", ist_hms(prev).c_str());
            double g = pyround(gap, 3);
            c_eng.on_reconnect(t.ts, g);
            p_eng.on_reconnect(g);
            sniper.on_disconnect();
            std::printf("[FEED] RECONNECT gap=%.1fs — 5m/15m clean warmup enforced\n", g);
        }
        prev = t.ts;
        has_prev = true;
        total++;
        ticks_since_pulse++;

        if (watch && (wall() - last_watch_wall) >= 10.0) {
            double now_w = wall();
            double tps_w = (double)(total - last_watch_ticks) / pmax(1e-6, now_w - last_watch_wall);
            std::string hold;
            for (auto& pd : sniper.pending)
                hold += (hold.empty() ? "" : ", ") + pd.sym + "(" + std::to_string((i64)(t.ts - pd.start_ts)) + "s)";
            i64 rej = 0;
            for (auto& kv : sniper.rejects) rej += kv.second;
            std::printf("[WATCH] data %s | ticks %s (%s/s) | queue 0 | RAM %ld MB | alerts %d/%d | hold: %s | rejects %s\n",
                        ist_hms(t.ts).c_str(), fmt_int_comma(total).c_str(), fmt_int_comma((i64)tps_w).c_str(),
                        rss_mb(), sniper.alerts_sent, cfg.daily_max, hold.empty() ? "-" : hold.c_str(),
                        fmt_int_comma(rej).c_str());
            std::fflush(stdout);
            last_watch_wall = now_w;
            last_watch_ticks = total;
        }
        if (t.seg == 2) {
            int id = intern(t.symbol);
            p_eng.state(t.symbol, id).on_fut_tick(t);
            continue;
        }
        if (t.seg != 0 && t.seg != 1) continue;
        int id = intern(t.symbol);
        if (!c_eng.on_tick(t, id, snap)) continue;
        p_eng.state(t.symbol, id).update(snap, rep);
        Latest& L = latest[id];
        L.seen = true; L.is_nifty = snap.is_nifty; L.day_chg = snap.day_chg_pct; L.atp = snap.atp; L.ltp = snap.ltp;
        L.regime = rep.oi_regime;

        if (snap.is_nifty) {
            update_nifty(snap, nifty);
        } else {
            bool has_c = det.detect(snap, rep, cand);
            if (trace && has_c)
                std::fprintf(trace, "C|%s|%s|%s|%s|%s|%s|%s|%s|%s\n", g17(cand.ts).c_str(), cand.symbol.c_str(),
                             cand.is_buy ? "BUY" : "SELL", ptype_s(cand.ptype), g17(cand.pattern_strength).c_str(),
                             g17(cand.structural_stop_level).c_str(), zone_s(cand.zone), cand.eod_tag.c_str(),
                             g17(cand.eod_deliv_ratio).c_str());
            std::vector<std::string> before_p;
            std::vector<std::pair<std::string, i64>> before_r;
            if (watch) {
                for (auto& pd : sniper.pending) before_p.push_back(pd.sym);
                before_r = sniper.rejects;
            }
            bool got = sniper.evaluate(has_c ? &cand : nullptr, snap, rep, nifty, alert);
            if (watch) {
                const std::string& sym = *snap.symbol;
                std::string tm = ist_hms(snap.ts);
                std::vector<std::string> new_r;
                for (auto& kv : sniper.rejects) {
                    i64 b = 0;
                    for (auto& bk : before_r) if (bk.first == kv.first) { b = bk.second; break; }
                    if (kv.second != b) new_r.push_back(kv.first);
                }
                bool stale = std::find(new_r.begin(), new_r.end(), "G6_ABORT_STALE") != new_r.end();
                for (auto& bs : before_p)
                    if (bs != sym && sniper.find_pending(bs) < 0)
                        std::printf("[%s] ✖ ABORT   %-12s %s\n", tm.c_str(), bs.c_str(),
                                    stale ? "STALE (no tick for >65s)" : ("EVICTED (slot taken by " + sym + ")").c_str());
                std::vector<std::string> own;
                for (auto& r : new_r) if (r != "G6_ABORT_STALE") own.push_back(r);
                bool was = std::find(before_p.begin(), before_p.end(), sym) != before_p.end();
                int now_i = sniper.find_pending(sym);
                if (got) {
                    std::printf("[%s] ✅ ALERT   %-12s %s %s score %.1f\n", tm.c_str(), sym.c_str(),
                                alert.is_buy ? "BUY" : "SELL", ptype_s(alert.ptype), alert.score);
                } else if (now_i >= 0 && !was) {
                    const Pending& pd = sniper.pending[now_i];
                    std::printf("[%s] ⏳ HOLD    %-12s %s %s score %.1f @ %.2f (20s check)\n", tm.c_str(), sym.c_str(),
                                pd.cand.is_buy ? "BUY" : "SELL", ptype_s(pd.cand.ptype), pd.init_score, pd.trigger_price);
                } else if (was && now_i < 0) {
                    std::string j;
                    for (auto& r : own) j += (j.empty() ? "" : ",") + r;
                    std::printf("[%s] ✖ ABORT   %-12s %s\n", tm.c_str(), sym.c_str(), j.empty() ? "?" : j.c_str());
                } else if (has_c) {
                    for (auto& r : own) {
                        auto key = std::make_pair(sym, r);
                        auto it = watch_last_rej.find(key);
                        if (it == watch_last_rej.end() || snap.ts - it->second >= 60.0) {
                            watch_last_rej[key] = snap.ts;
                            std::printf("[%s] · reject  %-12s %s %s -> %s\n", tm.c_str(), sym.c_str(),
                                        cand.is_buy ? "BUY" : "SELL", ptype_s(cand.ptype), r.c_str());
                        }
                    }
                }
            }

            if (got) {
                std::printf("\n%s\n\n", format_alert(alert).c_str());
                if (trace) std::fprintf(trace, "%s\n", alert_line(alert).c_str());
            }
        }
        i64 slot = (i64)snap.ts / 900;
        if (last_slot == -1) {
            last_slot = slot;
        } else if (slot > last_slot) {
            if (ist_hhmm(snap.ts) >= 930)
                print_pulse(snap.ts, nifty, latest, sniper, cfg.daily_max, ticks_since_pulse, wall());
            last_slot = slot;
            ticks_since_pulse = 0;
        }
    }
    sqlite3_finalize(st);
    sqlite3_close(db);

    std::printf("[REPLAY] Finished %s\n", db_path.c_str());
    std::printf("\n[MAIN] Shutting down gracefully...\n");
    std::printf("🛑 Scanner stopped (REPLAY) | Ticks: %s | A+ Alerts: %d/%d\n", fmt_int_comma(total).c_str(),
                sniper.alerts_sent, cfg.daily_max);
    std::printf("20s Aborts: %lld | Rejects: %s\n", sniper.aborts, py_dict(sniper.rejects).c_str());
    std::printf("[CPP_REPLAY] wall time %.1fs | RAM %ld MB\n", wall(), rss_mb());
    if (trace) {
        std::fprintf(trace, "S|%d|%lld|%s\n", sniper.alerts_sent, sniper.aborts, py_dict(sniper.rejects).c_str());
        std::fclose(trace);
    }
    return 0;
}
