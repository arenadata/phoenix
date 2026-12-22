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

import com.fasterxml.jackson.annotation.JsonIgnore;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import org.apache.phoenix.schema.PTable;
import org.apache.phoenix.thirdparty.com.google.common.base.Preconditions;

public class VerifyReport {

  public enum Setting {
    /** Phoenix and HBase must have the same number of rows */
    REQUIRE_EQUAL_COUNTS,
    /** An index that wasn't verified fails the report */
    REQUIRE_ALL_INDEXES,
    /** A local index that doesn't match its table is only a warning that tells how to repair it */
    ALLOW_WRONG_LOCAL_INDEXES,
    /** Only the indexes from {@link #requiredIndexes} must be correct */
    ONLY_REQUIRED_INDEXES
  }

  private static final String LOCAL_INDEX_ADVICE = ". Queries that use this index can return wrong"
      + " results until you drop it and create it again. Don't use ALTER INDEX ... REBUILD, Phoenix"
      + " can leave a local index empty after it";

  private final Map<String, String> skippedIndexes = new LinkedHashMap<>();
  private final Set<Setting> settings = EnumSet.noneOf(Setting.class);
  private final List<String> warnings = new ArrayList<>();

  private List<IndexResult> indexes = new ArrayList<>();

  private String table;
  private long phoenixRowCount;
  private long hbaseRowCount;
  /** Null if no names were given, empty for table without indexes */
  private Set<String> requiredIndexes;

  public void enable(Setting... enabled) {
    List<Setting> added = Arrays.asList(enabled);
    Preconditions.checkState(
        !added.contains(Setting.ONLY_REQUIRED_INDEXES) || requiredIndexes != null,
        "add the names of the required indexes first");
    settings.addAll(added);
  }

  private boolean isEnabled(Setting setting) {
    return settings.contains(setting);
  }

  public void addRequiredIndexes(Collection<String> names) {
    if (requiredIndexes == null) {
      requiredIndexes = new LinkedHashSet<>();
    }
    requiredIndexes.addAll(names);
  }

  /** Records an index that wasn't verified, with its state */
  public void skipIndex(String index, String state) {
    skippedIndexes.put(index, state);
  }

  public Map<String, String> getSkippedIndexes() {
    return Collections.unmodifiableMap(skippedIndexes);
  }

  public void addWarning(String warning) {
    warnings.add(warning);
  }

  public boolean passed() {
    return errors().isEmpty();
  }

  public List<String> errors() {
    List<String> errors = new ArrayList<>();
    errors.addAll(mismatchedIndexes(index -> !isOnlyWarning(index)));
    if (isEnabled(Setting.REQUIRE_EQUAL_COUNTS) && phoenixRowCount != hbaseRowCount) {
      errors.add(
        table + ": Phoenix reads " + phoenixRowCount + " rows but HBase holds " + hbaseRowCount);
    }
    if (isEnabled(Setting.REQUIRE_ALL_INDEXES)) {
      errors.addAll(skippedIndexes(index -> !isOptional(index)));
    }
    Set<String> reported = new HashSet<>(skippedIndexes.keySet());
    indexes.forEach(ir -> reported.add(ir.getIndex()));
    if (requiredIndexes != null) {
      requiredIndexes.stream().filter(name -> !reported.contains(name))
          .forEach(name -> errors.add(name + " is missing, so it wasn't verified"));
    }
    return errors;
  }

  public List<String> warnings() {
    List<String> warnings = new ArrayList<>(this.warnings);
    if (!isEnabled(Setting.REQUIRE_EQUAL_COUNTS) && phoenixRowCount != hbaseRowCount) {
      warnings.add(table + ": Phoenix reads " + phoenixRowCount + " rows but HBase holds "
        + hbaseRowCount + ". The counts differ when rows are written during the check, or when"
        + " Phoenix hides rows expired by TTL that no compaction has removed yet");
    }
    warnings.addAll(mismatchedIndexes(this::isOnlyWarning));
    warnings.addAll(
        skippedIndexes(index -> !isEnabled(Setting.REQUIRE_ALL_INDEXES) || isOptional(index)));
    return warnings;
  }

  private boolean isOptional(String index) {
    // just a warning for optional index
    return isEnabled(Setting.ONLY_REQUIRED_INDEXES) && !requiredIndexes.contains(index);
  }

  private boolean isOnlyWarning(IndexResult index) {
    return isOptional(index.getIndex()) || isAllowedLocalIndex(index);
  }

  private boolean isAllowedLocalIndex(IndexResult index) {
    return isEnabled(Setting.ALLOW_WRONG_LOCAL_INDEXES) && index.isLocal();
  }

  private List<String> mismatchedIndexes(Predicate<IndexResult> filter) {
    return indexes.stream().filter(ir -> !ir.passed() && filter.test(ir))
      .map(ir -> ir.getIndex() + ": " + ir.getMissing() + " missing, " + ir.getInvalid()
          + " invalid and " + ir.getExtra() + " extra index rows" + (isAllowedLocalIndex(ir)
                                                                     ? LOCAL_INDEX_ADVICE
                                                                     : ""))
      .collect(Collectors.toList());
  }

  private List<String> skippedIndexes(Predicate<String> filter) {
    return skippedIndexes.entrySet().stream().filter(entry -> filter.test(entry.getKey()))
      .map(
        entry -> entry.getKey() + " is " + entry.getValue() + ", not ACTIVE, so it wasn't verified")
      .collect(Collectors.toList());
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

    @JsonIgnore
    public boolean isLocal() {
      return PTable.IndexType.LOCAL.name().equals(type);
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
