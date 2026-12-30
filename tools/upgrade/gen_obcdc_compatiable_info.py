#!/usr/bin/env python3
# -*- coding: utf-8 -*-

# RUN THIS SCRIPT AFTER oceanbase_upgrade_dep.yml MODIFIED
#
# PREPARE: install yaml with `pip install PyYaml` before run this script
# RUN: run this script in tools/upgrade/ directory

import yaml
import os

def get_yaml(filename):
    yaml_data = None
    with open(filename, 'r', encoding='utf-8') as f:
        yaml_data = yaml.safe_load(f)
    return yaml_data

def dump_to_yaml_obj(content):
   return yaml.safe_dump(content, explicit_start=True, explicit_end=True, default_flow_style=False, encoding="utf-8")

def write_yaml_to_file(content, filename):
    with open(filename, 'w',) as f :
        yaml.safe_dump(content, f, explicit_start=True, explicit_end=True, default_flow_style=False, encoding="utf-8")
        print('Dump yaml format data to file successfully. File path: {0}'.format(filename))

def collect_can_upgrade_from(deps):
    # Build the reverse edges before walking them. The current version can
    # appear anywhere in the file and need not have any predecessors.
    predecessors = {}
    targets = []
    for entry in deps:
        version = str(entry['version'])
        if 'can_be_upgraded_to' not in entry:
            targets.append(version)
        for target in entry.get('can_be_upgraded_to', []):
            predecessors.setdefault(str(target), set()).add(version)

    if len(targets) != 1:
        raise ValueError("expected one current OceanBase version, found {0}".format(targets))

    current = targets[0]
    reachable = {current}
    pending = [current]
    while pending:
        for source in predecessors.get(pending.pop(), ()):
            if source not in reachable:
                reachable.add(source)
                pending.append(source)
    return current, sorted(reachable)


if __name__ == '__main__':
    dir_path = os.path.dirname(os.path.realpath(__file__))
    ob_upgrade_deps_file = dir_path + "/oceanbase_upgrade_dep.yml"
    obcdc_compatiable_info_file = dir_path + "/obcdc_compatiable_ob_info.yaml"
    ob_upgrade_deps = get_yaml(ob_upgrade_deps_file)
    current, compatible = collect_can_upgrade_from(ob_upgrade_deps or [])
    res_list = [{"compatiable_ob_version": compatible, "obcdc_version": current}]
    print(dump_to_yaml_obj(res_list))
    write_yaml_to_file(res_list, obcdc_compatiable_info_file)
