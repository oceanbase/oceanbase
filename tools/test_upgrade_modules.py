import copy
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

# The upgrade entry points import their sibling modules by name.
with patch.object(sys, 'path', [str(Path(__file__).parent / 'upgrade')] + sys.path):
    import do_upgrade_post as post
    import do_upgrade_pre as pre
    import opts
    from my_error import MyError


class UpgradeModuleTest(unittest.TestCase):
    def select(self, entry, modules=None):
        args = ['-h', 'localhost', '-P', '2881', '-u', 'test']
        if modules is not None:
            args.extend(['--module', modules])
        with patch.object(opts, 'g_opts', copy.deepcopy(opts.g_opts)), \
                patch.object(entry, 'config_logging_module'), \
                patch.object(entry, 'logging'), \
                patch.object(entry, 'do_upgrade') as upgrade:
            try:
                entry.do_upgrade_by_argv(args)
            except MyError:
                upgrade.assert_not_called()
                raise
            upgrade.assert_called_once()
            return upgrade.call_args[0][5]

    def test_default_and_all_only_include_runnable_modules(self):
        for entry, expected in [
            (pre, {'begin_upgrade', 'begin_rolling_upgrade', 'special_action', 'health_check'}),
            (post, {'health_check', 'end_rolling_upgrade', 'tenant_upgrade', 'end_upgrade', 'post_check'}),
        ]:
            for modules in (None, 'all', 'health_check,all'):
                with self.subTest(entry=entry.__name__, modules=modules):
                    self.assertEqual(expected, self.select(entry, modules))

    def test_explicit_modules(self):
        self.assertEqual({'begin_upgrade', 'health_check'},
                         self.select(pre, 'begin_upgrade,health_check,begin_upgrade'))
        self.assertEqual({'post_check', 'health_check'}, self.select(post, 'health_check,post_check'))

    def test_reject_wrong_phase_before_starting_upgrade(self):
        for entry, invalid in [(pre, 'post_check'), (post, 'begin_upgrade')]:
            for modules in (invalid, 'health_check,' + invalid, 'all,' + invalid):
                with self.subTest(entry=entry.__name__, modules=modules):
                    with self.assertRaisesRegex(MyError, 'invalid module: ' + invalid):
                        self.select(entry, modules)

    def test_reject_unknown_module_after_all(self):
        for entry in (pre, post):
            with self.assertRaisesRegex(MyError, 'invalid module: unknown'):
                self.select(entry, 'all,unknown')
