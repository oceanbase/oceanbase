#!/usr/bin/env python
# -*- coding: utf-8 -*-

from my_error import MyError

ALL_MODULE = 'all'

MODULE_BEGIN_UPGRADE          = 'begin_upgrade'
MODULE_BEGIN_ROLLING_UPGRADE  = 'begin_rolling_upgrade'
MODULE_SPECIAL_ACTION         = 'special_action'
MODULE_HEALTH_CHECK           = 'health_check'
MODULE_END_ROLLING_UPGRADE    = 'end_rolling_upgrade'
MODULE_TENANT_UPRADE          = 'tenant_upgrade'
MODULE_END_UPRADE             = 'end_upgrade'
MODULE_POST_CHECK             = 'post_check'

PRE_MODULES = frozenset([MODULE_BEGIN_UPGRADE, MODULE_BEGIN_ROLLING_UPGRADE,
                         MODULE_SPECIAL_ACTION, MODULE_HEALTH_CHECK])
POST_MODULES = frozenset([MODULE_HEALTH_CHECK, MODULE_END_ROLLING_UPGRADE,
                          MODULE_TENANT_UPRADE, MODULE_END_UPRADE, MODULE_POST_CHECK])

def parse_module_set(module_arg, allowed_modules):
  module_set = set()
  for module in module_arg.split(','):
    if module == ALL_MODULE:
      module_set.update(allowed_modules)
    elif module in allowed_modules:
      module_set.add(module)
    else:
      raise MyError('invalid module: {0}'.format(module))
  return module_set
