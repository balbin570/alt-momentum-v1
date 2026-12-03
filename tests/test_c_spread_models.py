"""C_SPREAD05 / C_SPREAD05_BTC: C ile ayni giris + spread filtresi, C ile ayni cikis."""
import copy
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

import main as app


class CSpreadModelTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        state = copy.deepcopy(app.V90_STATE)
        storage = copy.deepcopy(app.V915_STORAGE)
        self.addCleanup(lambda: (app.V90_STATE.clear(), app.V90_STATE.update(state)))
        self.addCleanup(lambda: (app.V915_STORAGE.clear(), app.V915_STORAGE.update(storage)))
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        for name, value in [('V90_LOCK', None), ('C_REMOTE_STORE', None),
                            ('V90_STATE_PATH', Path(tmp.name) / 'state.json')]:
            p = patch.object(app, name, value)
            p.start()
            self.addCleanup(p.stop)
        app.V90_STATE.update(trades=[], seen={}, signals=0, filter_observations={})
        app.V915_STORAGE.update(last_restore_status='NOT_ATTEMPTED', last_save_ok=True)

    async def scan(self, bid, btc_up=True):
        now = int(time.time() * 1000)
        candles = [dict(close=100. + i * .1, high=100. + i * .1,
                        volume=10., close_time=now - 1000) for i in range(24)]
        for c in candles[:11]:
            c['close'] = 90.
        candles[-13]['close'] = 100.
        candles[-1].update(close=104., volume=20.)
        for c in candles[-7:-1]:
            c['high'] = 104. / 1.005
        btc = copy.deepcopy(candles)
        if not btc_up:
            btc[-1]['close'] = 95.

        async def get_candles(client, symbol, limit=25):
            return btc if symbol == 'BTCUSDT' else candles
        with patch.object(app, 'build_universe', AsyncMock(return_value=[{'symbol': 'TESTUSDT'}])), \
             patch.object(app, 'get_completed_5m_candles', get_candles), \
             patch.object(app, 'get_json', AsyncMock(return_value={'askPrice': '104', 'bidPrice': str(bid)})), \
             patch.object(app, 'v902_notify', AsyncMock()):
            return await app.v90_scan_once()

    def variants(self):
        return sorted(t['variant'] for t in app.V90_STATE['trades'])

    async def test_low_spread_opens_c_and_both_arms_with_c_exit(self):
        await self.scan(103.96)  # spread ~0.038%
        self.assertEqual(['C', 'C_SPREAD05', 'C_SPREAD05_BTC'], self.variants())
        for t in app.V90_STATE['trades']:
            self.assertEqual(app.C_EXIT_VERSION, t['c_exit_version'])
            self.assertAlmostEqual(104 * (1 - app.C_TRAIL_PCT / 100), t['stop_price'])
            self.assertFalse(t['orders'])

    async def test_wide_spread_opens_only_c(self):
        result = await self.scan(103.9)  # spread ~0.096%
        self.assertEqual(['C'], self.variants())
        self.assertEqual(1, result['model_filters']['C_SPREAD05']['rejected']['spread_above_005'])

    async def test_btc_negative_blocks_only_btc_arm(self):
        await self.scan(103.96, btc_up=False)
        self.assertEqual(['C', 'C_SPREAD05'], self.variants())

    async def test_arms_keep_entering_when_c_review_blocked(self):
        with patch.object(app, 'c_review_status', lambda: {**app.model_review_status('C', '2099', 150), 'blocked': True}):
            await self.scan(103.96)
        self.assertEqual(['C_SPREAD05', 'C_SPREAD05_BTC'], self.variants())

    async def test_arm_exit_uses_c_trail_and_time(self):
        now = int(time.time() * 1000)
        t = dict(symbol='TESTUSDT', variant='C_SPREAD05', status='OPEN_SHADOW', entry_price=100.,
                 entry_ms=now - 121 * 60000, stop_price=97., max_bid=100., min_bid=100.,
                 c_exit_version=app.C_EXIT_VERSION, c_forward_version=app.C_FORWARD_VERSION)
        app.V90_STATE['trades'] = [t]
        with patch.object(app, 'get_json', AsyncMock(return_value={'bidPrice': '100.5'})), \
             patch.object(app, 'v902_notify', AsyncMock()):
            await app.v90_monitor(None)
        self.assertEqual('CLOSED_SHADOW', t['status'])
        self.assertEqual('TIME120', t['exit_reason'])


class TopGainersTests(unittest.TestCase):
    def test_filters_and_sorts(self):
        info = {"symbols": [
            {"symbol": s, "baseAsset": s[:-4], "quoteAsset": "USDT", "status": st, "isSpotTradingAllowed": True,
             "permissionSets": [g]}
            for s, st, g in [("AAAUSDT", "TRADING", ["SPOT", "TRD_GRP_024"]), ("BBBUSDT", "TRADING", ["SPOT", "TRD_GRP_024"]),
                             ("OLDUSDT", "BREAK", ["SPOT", "TRD_GRP_024"]), ("LOWUSDT", "TRADING", ["SPOT", "TRD_GRP_024"]),
                             ("AAPLBUSDT", "TRADING", ["SPOT"]), ("ANTBUSDT", "TRADING", ["SPOT"])]]}
        tick = [{"symbol": "AAAUSDT", "priceChangePercent": "5", "lastPrice": "1", "quoteVolume": "200000", "count": 1},
                {"symbol": "BBBUSDT", "priceChangePercent": "12", "lastPrice": "2", "quoteVolume": "300000", "count": 1},
                {"symbol": "OLDUSDT", "priceChangePercent": "90", "lastPrice": "1", "quoteVolume": "900000", "count": 1},
                {"symbol": "LOWUSDT", "priceChangePercent": "50", "lastPrice": "1", "quoteVolume": "10", "count": 1},
                {"symbol": "AAPLBUSDT", "priceChangePercent": "40", "lastPrice": "1", "quoteVolume": "900000", "count": 1},
                {"symbol": "ANTBUSDT", "priceChangePercent": "30", "lastPrice": "1", "quoteVolume": "900000", "count": 1}]
        r = app.top_gainers_from(info, tick)
        self.assertEqual(["BBBUSDT", "AAAUSDT"], [x["symbol"] for x in r])


class NonCryptoFilterTests(unittest.TestCase):
    def test_disabled_when_group_missing_everywhere(self):
        syms = [{"symbol": "XUSDT", "quoteAsset": "USDT", "status": "TRADING", "permissionSets": [["SPOT"]]}]
        self.assertFalse(app.non_crypto_filter_active(syms))
        self.assertFalse(app.is_non_crypto_symbol(syms[0], False))
class DailySummaryTests(unittest.TestCase):
    def setUp(self):
        self.saved = list(app.V90_STATE.get("trades", []))

    def tearDown(self):
        app.V90_STATE["trades"] = self.saved

    def test_summary_mentions_all_models(self):
        from datetime import datetime, timezone
        app.V90_STATE["trades"] = [{"variant": "C_SPREAD05", "status": "CLOSED_SHADOW",
            "entry_utc": "2026-12-04T00:00:00+00:00", "exit_utc": "2026-12-04T01:00:00+00:00", "net_pct": 0.5}]
        txt = app.daily_summary_text(datetime(2026, 12, 4, 6, tzinfo=timezone.utc))
        for m in ("C:", "C_SPREAD05:", "C_SPREAD05_BTC:", "1/150", "+0.50%", "GERCEK EMIR YOK"):
            self.assertIn(m, txt)


class NotifiedPersistenceTests(unittest.TestCase):
    def test_notified_flags_survive_save_and_load(self):
        import json, tempfile
        from pathlib import Path
        from unittest.mock import patch
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / "state.json"
            saved_state = copy.deepcopy(app.V90_STATE)
            saved_storage = copy.deepcopy(app.V915_STORAGE)
            try:
                with patch.object(app, "V90_STATE_PATH", path), patch.object(app, "C_REMOTE_STORE", None):
                    app.V915_STORAGE.update(last_restore_status="RESTORED")
                    app.notified_set("pb_review", "DURDURULDU")
                    app.v903_save_state()
                    app.V90_STATE["telegram"].pop("notified", None)
                    self.assertIsNone(app.notified_get("pb_review"))
                    app.v903_load_state()
                    self.assertEqual("DURDURULDU", app.notified_get("pb_review"))
            finally:
                app.V90_STATE.clear(); app.V90_STATE.update(saved_state)
                app.V915_STORAGE.clear(); app.V915_STORAGE.update(saved_storage)
