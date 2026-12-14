#!/usr/bin/env python
############################################################################
#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
############################################################################

# Runs the phoenix-backup command line:
#
#   phoenix_backup.py [-D name=value ...] <command> [options]
#
# 'phoenix_backup.py --help' lists the commands.
#
# The cluster comes from hbase-site.xml in HBASE_CONF_DIR. Snapshot export and import
# (ExportSnapshot) and index checks (IndexTool) are MapReduce jobs: the classpath of the
# 'hadoop' command (or HADOOP_CLASSPATH when there is no 'hadoop' command) supplies the
# MapReduce runtime, and HADOOP_CONF_DIR says where the jobs run.

from __future__ import print_function
import os
import sys
import phoenix_utils

PHOENIX_BACKUP_JAR_PATTERN = "phoenix-backup-*[!s].jar"


def find_backup_jar():
    jar = phoenix_utils.find(PHOENIX_BACKUP_JAR_PATTERN,
        os.path.join(phoenix_utils.current_dir, "..", "phoenix-backup", "target", "*"))
    if jar == "":
        jar = phoenix_utils.findFileInPathWithoutRecursion(PHOENIX_BACKUP_JAR_PATTERN,
            os.path.join(phoenix_utils.current_dir, "..", "lib"))
    if jar == "":
        jar = phoenix_utils.findFileInPathWithoutRecursion(PHOENIX_BACKUP_JAR_PATTERN,
            os.path.join(phoenix_utils.current_dir, ".."))
    return jar


phoenix_utils.setPath()

phoenix_backup_jar = find_backup_jar()
if phoenix_backup_jar == "":
    print("Cannot find the phoenix-backup jar next to " + phoenix_utils.current_dir,
        file=sys.stderr)
    sys.exit(9)

mapreduce_classpath = phoenix_utils.hadoop_classpath or \
    os.getenv('HADOOP_CLASSPATH', '').rstrip()
if not mapreduce_classpath:
    print("Warning: no Hadoop classpath (no 'hadoop' command and no HADOOP_CLASSPATH): "
        "snapshot export and import and index checks run as MapReduce jobs and will fail",
        file=sys.stderr)

args = phoenix_utils.shell_quote(sys.argv[1:])

opts = os.getenv('PHOENIX_OPTS') or os.getenv('HBASE_OPTS') or ''

java_cmd = phoenix_utils.java + ' ' + phoenix_utils.jvm_module_flags + \
    ' ' + opts + \
    ' -cp "' + phoenix_utils.hbase_conf_dir + os.pathsep + phoenix_utils.hadoop_conf + \
    os.pathsep + phoenix_utils.slf4j_backend_jar + \
    os.pathsep + phoenix_utils.logging_jar + \
    os.pathsep + phoenix_utils.phoenix_client_embedded_jar + \
    os.pathsep + phoenix_backup_jar + \
    os.pathsep + mapreduce_classpath + \
    '" -Djava.util.logging.config.class=org.apache.hadoop.hbase.logging.JulToSlf4jInitializer ' + \
    ('' if '-Dlog4j2.configurationFile' in opts else ' -Dlog4j2.configurationFile=file:'
        + os.path.join(phoenix_utils.current_dir, "log4j2.properties")) + \
    " org.apache.phoenix.backup.cli.PhoenixBackupTool " + args

os.execl("/bin/sh", "/bin/sh", "-c", java_cmd)
