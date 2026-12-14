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
package org.apache.phoenix.backup.verify;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class VerifyReport {

  private final Map<String, String> skippedIndexes = new LinkedHashMap<>();
  private final Set<String> requiredIndexes = new LinkedHashSet<>();

  private List<IndexResult> indexes = new ArrayList<>();
  private String table;
  private long phoenixRowCount;
  private long hbaseRowCount;
  private int sampledRows;
  private boolean equalCountsRequired;
  private boolean allIndexesRequired;

  public void requireEqualCounts() {
    equalCountsRequired = true;
  }

  /** An index that wasn't verified fails the report */
  public void requireAllIndexes() {
    allIndexesRequired = true;
  }

  /** Each of these indexes must be in the report: one that isn't was dropped */
  public void requireIndexes(Collection<String> names) {
    requiredIndexes.addAll(names);
  }

  /** Records an index that wasn't verified, with its state */
  public void skipIndex(String index, String state) {
    skippedIndexes.put(index, state);
  }

  public Map<String, String> getSkippedIndexes() {
    return Collections.unmodifiableMap(skippedIndexes);
  }

  public boolean passed() {
    return errors().isEmpty();
  }

  public List<String> errors() {
    List<String> errors = new ArrayList<>();
    indexes.stream().filter(ir -> !ir.passed())
      .forEach(ir -> errors.add(ir.getIndex() + ": " + ir.getMissing() + " missing, "
        + ir.getInvalid() + " invalid and " + ir.getExtra() + " extra index rows"));
    if (equalCountsRequired && phoenixRowCount != hbaseRowCount) {
      errors.add(
        table + ": Phoenix reads " + phoenixRowCount + " rows but HBase holds " + hbaseRowCount);
    }
    if (allIndexesRequired) {
      errors.addAll(skippedIndexWarnings());
    }
    Set<String> reported = new HashSet<>(skippedIndexes.keySet());
    indexes.forEach(ir -> reported.add(ir.getIndex()));
    requiredIndexes.stream().filter(name -> !reported.contains(name))
      .forEach(name -> errors.add(name + " is missing, so it wasn't verified"));
    return errors;
  }

  public List<String> warnings() {
    List<String> warnings = new ArrayList<>();
    if (!equalCountsRequired && phoenixRowCount != hbaseRowCount) {
      warnings.add(table + ": Phoenix reads " + phoenixRowCount + " rows but HBase holds "
        + hbaseRowCount + ". The counts differ when rows are written during the check, or when"
        + " Phoenix hides rows expired by TTL that no compaction has removed yet");
    }
    if (!allIndexesRequired) {
      warnings.addAll(skippedIndexWarnings());
    }
    return warnings;
  }

  private List<String> skippedIndexWarnings() {
    List<String> result = new ArrayList<>();
    skippedIndexes.forEach(
      (index, state) -> result.add(index + " is " + state + ", not ACTIVE, so it wasn't verified"));
    return result;
  }

  public String getTable() {
    return table;
  }

  public void setTable(String table) {
    this.table = table;
  }

  public long getPhoenixRowCount() {
    return phoenixRowCount;
  }

  public void setPhoenixRowCount(long phoenixRowCount) {
    this.phoenixRowCount = phoenixRowCount;
  }

  public long getHbaseRowCount() {
    return hbaseRowCount;
  }

  public void setHbaseRowCount(long hbaseRowCount) {
    this.hbaseRowCount = hbaseRowCount;
  }

  public int getSampledRows() {
    return sampledRows;
  }

  public void setSampledRows(int sampledRows) {
    this.sampledRows = sampledRows;
  }

  public List<IndexResult> getIndexes() {
    return indexes;
  }

  public void setIndexes(List<IndexResult> indexes) {
    this.indexes = indexes;
  }

  public static class IndexResult {
    private String index;
    /** {@link org.apache.phoenix.schema.PTable.IndexType} */
    private String type;
    private long valid;
    private long missing;
    private long invalid;
    private long extra;
    private boolean rebuilt;

    public boolean passed() {
      return missing == 0 && invalid == 0 && extra == 0;
    }

    public long getExtra() {
      return extra;
    }

    public void setExtra(long extra) {
      this.extra = extra;
    }

    public String getIndex() {
      return index;
    }

    public void setIndex(String index) {
      this.index = index;
    }

    public String getType() {
      return type;
    }

    public void setType(String type) {
      this.type = type;
    }

    public long getValid() {
      return valid;
    }

    public void setValid(long valid) {
      this.valid = valid;
    }

    public long getMissing() {
      return missing;
    }

    public void setMissing(long missing) {
      this.missing = missing;
    }

    public long getInvalid() {
      return invalid;
    }

    public void setInvalid(long invalid) {
      this.invalid = invalid;
    }

    public boolean isRebuilt() {
      return rebuilt;
    }

    public void setRebuilt(boolean rebuilt) {
      this.rebuilt = rebuilt;
    }
  }
}
