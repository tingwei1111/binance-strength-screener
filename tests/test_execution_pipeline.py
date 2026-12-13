"""Offline publication -> tick -> protected position -> settlement integration.

The source documents use the real strategy fixtures and publication verifier.
Only the exchange transport is replaced; no credentials or network are used.
"""

from copy import deepcopy
from datetime import timedelta
from decimal import Decimal
import hashlib
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from execution_service import Config, ExecutionService
from execution_signals import publish_trade_signals
from pipeline_utils import atomic_write_json
from strategy_policy import apply_exit_plan
from tests import test_execution_service as exchange_fixtures
from tests import test_execution_signals as signal_fixtures


class ExecutionPipelineTests(unittest.TestCase):
    def test_published_ready_generation_runs_through_tick_and_deduplicates_after_restart(self):
        source = signal_fixtures.ExecutionSignalsTests()
        source.setUp()
        self.addCleanup(source.doCleanups)
        now = source.now
        clock = lambda: now

        with TemporaryDirectory() as temporary, patch(
                'socket.create_connection', side_effect=AssertionError('offline test attempted network')):
            root = Path(temporary)
            feed, publication = source.publish(root)
            self.assertEqual(publication['status'], 'published')
            self.assertEqual(publication['rejected'], [])
            self.assertEqual(len(publication['signals']), 1)
            signal = publication['signals'][0]
            sid, symbol = signal['signal_id'], signal['symbol']

            exchange = exchange_fixtures.FakeExchange(clock)
            exchange.metadata['symbols'][0]['symbol'] = symbol
            exchange.entry_price = Decimal(signal['reference_price'])
            exchange.exit_price = exchange.entry_price + Decimal('1')
            exchange.asks = [[str(exchange.entry_price), '100']]
            exchange.bids = [[str(exchange.entry_price-Decimal('.01')), '100']]
            exchange.position_overrides = {'markPrice': str(exchange.entry_price),
                                           'liquidationPrice': '0'}
            # The unchanged strategy fixture has a wide stop; one-times demo
            # leverage keeps that legitimate source plan within the service guard.
            config = Config(mode='testnet', enabled=True, submit_orders=True, leverage=1)
            directory = root/'execution'
            service = ExecutionService(directory, exchange, config, clock)

            opened = service.tick(feed)
            self.assertEqual(opened['input_status'], 'verified')
            self.assertEqual(opened['decisions'], [{'signal_id': sid, 'symbol': symbol, 'result': 'OPEN'}])
            row = service.ledger.get('testnet', sid)
            self.assertEqual(row['signal'], signal)
            self.assertTrue(row['protection_confirmed'])
            self.assertEqual(len(exchange.entries()), 1)
            self.assertEqual({order['kind'] for order in service.ledger.orders('testnet', sid)},
                             {'entry', 's', 't'})
            self.assertEqual({order['type'] for order in exchange.writes('new_algo_order')},
                             {'STOP_MARKET', 'TAKE_PROFIT_MARKET'})
            self.assertEqual(len(exchange.writes('new_algo_order')), 2)

            # A real restart reopens SQLite and consumes the same verified feed.
            service = ExecutionService(directory, exchange, config, clock)
            repeated = service.tick(feed)
            self.assertEqual(repeated['decisions'][0]['result'], 'DUPLICATE')
            self.assertEqual(len(exchange.entries()), 1)
            self.assertEqual(len(exchange.writes('new_algo_order')), 2)

            # Republish a new, fully committed generation for the same plan,
            # with a fresh quote. This changes publication identity, not order identity.
            now += timedelta(seconds=10)
            pending, ready = deepcopy(source.pending), deepcopy(source.ready)
            for document in (pending, ready):
                document['execution_id'] = 'second-valid-monitor-generation'
                document['checked_utc'] = now.isoformat()
                document['candidates'][0]['quote_observed_utc'] = now.isoformat()
                apply_exit_plan(document['candidates'][0])
            state_path, ready_path, commit_path = (root/name for name in (
                'pending_execution.json', 'execution_ready.json', 'data_commit.json'))
            atomic_write_json(state_path, pending)
            atomic_write_json(ready_path, ready)
            raw_pending = state_path.read_bytes()
            atomic_write_json(commit_path, {
                'status': 'committed', 'execution_id': pending['execution_id'],
                'signal_bar_close_utc': pending['signal_bar_close_utc'],
                'versions': pending['strategy_versions'],
                'artifacts': {state_path.name: {'bytes': len(raw_pending),
                                               'sha256': hashlib.sha256(raw_pending).hexdigest()}},
            })
            refreshed = publish_trade_signals(state_path, ready_path, commit_path, now=now)
            self.assertEqual(refreshed['status'], 'published')
            self.assertEqual(refreshed['rejected'], [])
            self.assertEqual(refreshed['signals'][0]['signal_id'], sid)
            self.assertNotEqual(refreshed['publication_id'], publication['publication_id'])
            self.assertNotEqual(refreshed['signals'][0]['source_execution_id'], signal['source_execution_id'])
            republished = service.tick(feed)
            self.assertEqual(republished['input_status'], 'verified')
            self.assertEqual(republished['decisions'][0]['result'], 'DUPLICATE')
            self.assertEqual(len(exchange.entries()), 1)

            # tick must manage the existing position even after its source feed
            # naturally expires. The 24-hour exit flows through the same service.
            now = source.now+timedelta(hours=24)
            closed = service.tick(feed)
            self.assertEqual(closed['state'], 'waiting_for_valid_signals')
            self.assertEqual(closed['input_status'], 'unavailable_or_stale')
            row = service.ledger.get('testnet', sid)
            quantity = Decimal(row['quantity'])
            self.assertEqual(row['status'], 'CLOSED')
            self.assertEqual(row['exit_reason'], 'max_hold_24h')
            self.assertTrue(row['accounting_complete'])
            self.assertTrue(row['position_confirmed_zero'])
            self.assertEqual(exchange.position, 0)
            self.assertEqual(Decimal(row['gross_pnl_usdt']), quantity)
            expected_fees = quantity*(exchange.entry_price+exchange.exit_price)*Decimal('.0005')
            self.assertEqual(Decimal(row['fees_usdt']), expected_fees)
            self.assertEqual(Decimal(row['net_pnl_usdt']), quantity-expected_fees)
            self.assertEqual(Decimal(row['funding_usdt']), 0)
            self.assertEqual(len(exchange.entries()), 1)
            self.assertEqual(len(exchange.exits()), 1)
            self.assertEqual(exchange.exits()[0]['reduceOnly'], 'true')
            self.assertEqual(len(exchange.writes('cancel_algo_order')), 2)
            self.assertEqual({order['kind'] for order in service.ledger.orders('testnet', sid)},
                             {'entry', 's', 't', 'x'})

            exported = service.ledger.export('testnet')
            self.assertEqual(len(exported['entries']), 1)
            self.assertTrue(exported['events'])
            self.assertEqual({order['status'] for order in exported['orders']}, {'FILLED', 'CANCELED'})
            persisted = json.loads((directory/'status.json').read_text())
            self.assertEqual(persisted['ledger']['entries'][0]['status'], 'CLOSED')
            self.assertEqual(persisted['ledger']['entries'][0]['net_pnl_usdt'], row['net_pnl_usdt'])
            self.assertEqual(service.ledger.list('paper'), [])
            self.assertFalse(service.halt_path.exists())


if __name__ == '__main__':
    unittest.main()
