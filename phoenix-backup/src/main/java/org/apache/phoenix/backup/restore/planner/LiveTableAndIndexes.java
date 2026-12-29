/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.phoenix.backup.restore.planner;

import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import org.apache.phoenix.backup.catalog.TableLookup;
import org.apache.phoenix.backup.model.ObjectRef;
import org.apache.phoenix.schema.PTable;
import org.apache.phoenix.schema.PTableType;

/**
 * The table to restore and its indexes as they are in the cluster now, with the HBase tables that
 * hold their data. The planner needs them to know what the restore will replace. Everything is
 * empty if the table was dropped.
 * <p>
 * Phoenix objects and HBase tables don't always match one to one. A local index is stored in the
 * HBase table of its data table, a global index has its own:
 *
 * <pre>
 * {@code
 * Phoenix object     HBase table
 * ORDERS (table)  -> ORDERS
 * IDX_L  (local)  -> ORDERS
 * IDX_G  (global) -> IDX_G
 * }
 * </pre>
 *
 * The planner uses these parts:
 * <ul>
 * <li>{@code indexes}: live indexes. Those that aren't in the backup were created after it.</li>
 * <li>{@code owners}: for each HBase table, the Phoenix objects stored in it. An existing HBase
 * table without an owner is a conflict, because the restore would replace unknown data.</li>
 * <li>{@code names}: the table and all its indexes. If any other Phoenix object uses the same HBase
 * tables, that's a conflict, because the restore would replace its data too.</li>
 * </ul>
 */
public class LiveTableAndIndexes {
  private final Map<String, PTable> indexes = new TreeMap<>();
  private final Map<String, Set<String>> owners = new TreeMap<>();
  private final Set<ObjectRef> names = new LinkedHashSet<>();

  void add(PTable pTable) {
    names.add(TableLookup.refOf(pTable));
    String name = pTable.getName().getString();
    owners.computeIfAbsent(pTable.getPhysicalName().getString(), k -> new TreeSet<>()).add(name);
    if (pTable.getType() == PTableType.INDEX) {
      indexes.put(name, pTable);
    }
  }

  Map<String, PTable> getIndexes() {
    return Collections.unmodifiableMap(indexes);
  }

  Map<String, Set<String>> getOwners() {
    return Collections.unmodifiableMap(owners);
  }

  Set<ObjectRef> getNames() {
    return Collections.unmodifiableSet(names);
  }
}
