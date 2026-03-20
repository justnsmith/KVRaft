#include "engine.h"
#include "memtable.h"
#include "sstable.h"
#include "test_framework.h"
#include <filesystem>
#include <map>
#include <string>

// ────────────────────────────────────────────────────
// MemTable scan tests
// ────────────────────────────────────────────────────

bool test_memtable_scan_basic(TestFramework &) {
    MemTable mt;
    mt.put("apple", "a", 1);
    mt.put("banana", "b", 2);
    mt.put("cherry", "c", 3);
    mt.put("date", "d", 4);

    auto result = mt.scan("banana", "cherry");
    ASSERT_EQ(result.size(), 2u, "Should return 2 entries");
    ASSERT_TRUE(result.count("banana"), "banana should be in result");
    ASSERT_TRUE(result.count("cherry"), "cherry should be in result");
    ASSERT_EQ(result["banana"].value, "b", "banana value should match");
    ASSERT_EQ(result["cherry"].value, "c", "cherry value should match");
    return true;
}

bool test_memtable_scan_full_range(TestFramework &) {
    MemTable mt;
    mt.put("a", "1", 1);
    mt.put("b", "2", 2);
    mt.put("c", "3", 3);

    auto result = mt.scan("a", "c");
    ASSERT_EQ(result.size(), 3u, "Full range should return all entries");
    return true;
}

bool test_memtable_scan_empty_range(TestFramework &) {
    MemTable mt;
    mt.put("apple", "a", 1);
    mt.put("banana", "b", 2);

    auto result = mt.scan("mango", "zebra");
    ASSERT_EQ(result.size(), 0u, "Non-overlapping range should return empty");
    return true;
}

bool test_memtable_scan_single_key(TestFramework &) {
    MemTable mt;
    mt.put("key1", "v1", 1);
    mt.put("key2", "v2", 2);
    mt.put("key3", "v3", 3);

    auto result = mt.scan("key2", "key2");
    ASSERT_EQ(result.size(), 1u, "Single-key scan should return one entry");
    ASSERT_EQ(result["key2"].value, "v2", "Value should match");
    return true;
}

bool test_memtable_scan_includes_tombstones(TestFramework &) {
    MemTable mt;
    mt.put("key1", "v1", 1);
    mt.del("key2", 2); // tombstone
    mt.put("key3", "v3", 3);

    // scan returns raw entries including tombstones (engine layer filters them)
    auto result = mt.scan("key1", "key3");
    ASSERT_EQ(result.size(), 3u, "MemTable scan includes tombstones");
    ASSERT_TRUE(result["key2"].type == EntryType::DELETE, "Tombstone should be present");
    return true;
}

// ────────────────────────────────────────────────────
// SSTable scan tests
// ────────────────────────────────────────────────────

class SSTableScanFixture {
  public:
    void setUp() {
        dir_ = "data_scan_test/sstables/";
        std::filesystem::create_directories(dir_);
    }
    void tearDown() {
        std::filesystem::remove_all("data_scan_test");
    }
    const std::string &dir() const { return dir_; }

  private:
    std::string dir_;
};

bool test_sstable_scan_basic(TestFramework &) {
    SSTableScanFixture fix;
    fix.setUp();

    std::map<std::string, Entry> snap;
    snap["apple"] = Entry{"a", 1, EntryType::PUT};
    snap["banana"] = Entry{"b", 2, EntryType::PUT};
    snap["cherry"] = Entry{"c", 3, EntryType::PUT};
    snap["date"] = Entry{"d", 4, EntryType::PUT};

    SSTable sst = SSTable::flush(snap, fix.dir(), 1);
    auto result = sst.scan("banana", "cherry");

    ASSERT_EQ(result.size(), 2u, "Should return 2 entries");
    ASSERT_TRUE(result.count("banana"), "banana should be present");
    ASSERT_TRUE(result.count("cherry"), "cherry should be present");
    ASSERT_EQ(result["banana"].value, "b", "banana value should match");
    ASSERT_EQ(result["cherry"].value, "c", "cherry value should match");

    fix.tearDown();
    return true;
}

bool test_sstable_scan_non_overlapping(TestFramework &) {
    SSTableScanFixture fix;
    fix.setUp();

    std::map<std::string, Entry> snap;
    snap["a"] = Entry{"1", 1, EntryType::PUT};
    snap["b"] = Entry{"2", 2, EntryType::PUT};
    snap["c"] = Entry{"3", 3, EntryType::PUT};

    SSTable sst = SSTable::flush(snap, fix.dir(), 2);
    auto result = sst.scan("x", "z");
    ASSERT_EQ(result.size(), 0u, "Non-overlapping range should return empty");

    fix.tearDown();
    return true;
}

bool test_sstable_scan_large(TestFramework &) {
    SSTableScanFixture fix;
    fix.setUp();

    // Insert enough entries to span multiple index intervals
    std::map<std::string, Entry> snap;
    for (int i = 0; i < 200; i++) {
        std::string key = "key_" + std::string(4 - std::to_string(i).length(), '0') + std::to_string(i);
        snap[key] = Entry{"val" + std::to_string(i), static_cast<uint64_t>(i + 1), EntryType::PUT};
    }

    SSTable sst = SSTable::flush(snap, fix.dir(), 3);

    // Scan a sub-range
    auto result = sst.scan("key_0050", "key_0099");
    ASSERT_EQ(result.size(), 50u, "Should return exactly 50 entries");
    ASSERT_TRUE(result.count("key_0050"), "key_0050 should be present");
    ASSERT_TRUE(result.count("key_0099"), "key_0099 should be present");
    ASSERT_TRUE(!result.count("key_0049"), "key_0049 should be excluded");
    ASSERT_TRUE(!result.count("key_0100"), "key_0100 should be excluded");

    fix.tearDown();
    return true;
}

bool test_sstable_scan_includes_tombstones(TestFramework &) {
    SSTableScanFixture fix;
    fix.setUp();

    std::map<std::string, Entry> snap;
    snap["key1"] = Entry{"v1", 1, EntryType::PUT};
    snap["key2"] = Entry{"", 2, EntryType::DELETE};
    snap["key3"] = Entry{"v3", 3, EntryType::PUT};

    SSTable sst = SSTable::flush(snap, fix.dir(), 4);
    auto result = sst.scan("key1", "key3");
    ASSERT_EQ(result.size(), 3u, "SSTable scan should include tombstones");
    ASSERT_TRUE(result["key2"].type == EntryType::DELETE, "key2 should be a tombstone");

    fix.tearDown();
    return true;
}

// ────────────────────────────────────────────────────
// StorageEngine scan tests
// ────────────────────────────────────────────────────

class EngineScanFixture {
  public:
    EngineScanFixture() : engine_(nullptr) {}

    void setUp() {
        tearDown();
        engine_ = std::make_unique<StorageEngine>("data_scan_engine");
    }

    void tearDown() {
        engine_.reset();
        try {
            std::filesystem::remove_all("data_scan_engine");
        } catch (...) {
        }
    }

    StorageEngine &engine() { return *engine_; }

  private:
    std::unique_ptr<StorageEngine> engine_;
};

bool test_engine_scan_basic(TestFramework &) {
    EngineScanFixture fix;
    fix.setUp();
    auto &e = fix.engine();

    e.put("apple", "a");
    e.put("banana", "b");
    e.put("cherry", "c");
    e.put("date", "d");

    auto result = e.scan("banana", "cherry");
    ASSERT_EQ(result.size(), 2u, "Should return 2 entries");
    ASSERT_EQ(result["banana"], "b", "banana value should match");
    ASSERT_EQ(result["cherry"], "c", "cherry value should match");

    fix.tearDown();
    return true;
}

bool test_engine_scan_filters_tombstones(TestFramework &) {
    EngineScanFixture fix;
    fix.setUp();
    auto &e = fix.engine();

    e.put("key1", "v1");
    e.put("key2", "v2");
    e.put("key3", "v3");
    e.del("key2");

    auto result = e.scan("key1", "key3");
    ASSERT_EQ(result.size(), 2u, "Deleted key should be excluded");
    ASSERT_TRUE(!result.count("key2"), "Deleted key should not appear");
    ASSERT_EQ(result["key1"], "v1", "key1 should be correct");
    ASSERT_EQ(result["key3"], "v3", "key3 should be correct");

    fix.tearDown();
    return true;
}

bool test_engine_scan_after_flush(TestFramework &) {
    EngineScanFixture fix;
    fix.setUp();
    auto &e = fix.engine();

    e.put("key1", "v1");
    e.put("key2", "v2");
    e.put("key3", "v3");
    e.flush();

    auto result = e.scan("key1", "key3");
    ASSERT_EQ(result.size(), 3u, "Scan across SSTable should return all entries");
    ASSERT_EQ(result["key1"], "v1", "key1 correct");
    ASSERT_EQ(result["key2"], "v2", "key2 correct");
    ASSERT_EQ(result["key3"], "v3", "key3 correct");

    fix.tearDown();
    return true;
}

bool test_engine_scan_memtable_overrides_sstable(TestFramework &) {
    EngineScanFixture fix;
    fix.setUp();
    auto &e = fix.engine();

    e.put("key1", "old");
    e.put("key2", "old");
    e.flush();

    // Overwrite key1 in memtable
    e.put("key1", "new");

    auto result = e.scan("key1", "key2");
    ASSERT_EQ(result.size(), 2u, "Both keys should be returned");
    ASSERT_EQ(result["key1"], "new", "Memtable value should override SSTable");
    ASSERT_EQ(result["key2"], "old", "key2 should be from SSTable");

    fix.tearDown();
    return true;
}

bool test_engine_scan_delete_overrides_sstable(TestFramework &) {
    EngineScanFixture fix;
    fix.setUp();
    auto &e = fix.engine();

    e.put("key1", "v1");
    e.put("key2", "v2");
    e.flush();

    // Delete key1 via memtable (tombstone overrides SSTable)
    e.del("key1");

    auto result = e.scan("key1", "key2");
    ASSERT_EQ(result.size(), 1u, "Deleted key should be hidden even if in SSTable");
    ASSERT_TRUE(!result.count("key1"), "key1 should not appear");
    ASSERT_EQ(result["key2"], "v2", "key2 should still be present");

    fix.tearDown();
    return true;
}

bool test_engine_scan_empty_range(TestFramework &) {
    EngineScanFixture fix;
    fix.setUp();
    auto &e = fix.engine();

    e.put("apple", "a");
    e.put("banana", "b");

    auto result = e.scan("mango", "zebra");
    ASSERT_EQ(result.size(), 0u, "Non-overlapping range should be empty");

    fix.tearDown();
    return true;
}

bool test_engine_scan_across_multiple_flushes(TestFramework &) {
    EngineScanFixture fix;
    fix.setUp();
    auto &e = fix.engine();

    // Spread data across several SSTables
    e.put("key_a", "va");
    e.put("key_b", "vb");
    e.flush();

    e.put("key_c", "vc");
    e.put("key_d", "vd");
    e.flush();

    e.put("key_e", "ve");

    auto result = e.scan("key_a", "key_e");
    ASSERT_EQ(result.size(), 5u, "Should collect all keys across SSTables and memtable");

    fix.tearDown();
    return true;
}

bool test_engine_scan_single_key_boundary(TestFramework &) {
    EngineScanFixture fix;
    fix.setUp();
    auto &e = fix.engine();

    e.put("key1", "v1");
    e.put("key2", "v2");
    e.put("key3", "v3");

    // Both bounds are the same key — inclusive range of one
    auto result = e.scan("key2", "key2");
    ASSERT_EQ(result.size(), 1u, "Should return exactly one key");
    ASSERT_EQ(result["key2"], "v2", "Should return the right value");

    fix.tearDown();
    return true;
}

// ────────────────────────────────────────────────────
// Runner
// ────────────────────────────────────────────────────

void run_scan_tests(TestFramework &framework) {
    std::cout << "Running Scan Tests" << std::endl;
    std::cout << "========================================" << std::endl;

    // MemTable
    framework.run("test_memtable_scan_basic", [&]() { return test_memtable_scan_basic(framework); });
    framework.run("test_memtable_scan_full_range", [&]() { return test_memtable_scan_full_range(framework); });
    framework.run("test_memtable_scan_empty_range", [&]() { return test_memtable_scan_empty_range(framework); });
    framework.run("test_memtable_scan_single_key", [&]() { return test_memtable_scan_single_key(framework); });
    framework.run("test_memtable_scan_includes_tombstones", [&]() { return test_memtable_scan_includes_tombstones(framework); });

    // SSTable
    framework.run("test_sstable_scan_basic", [&]() { return test_sstable_scan_basic(framework); });
    framework.run("test_sstable_scan_non_overlapping", [&]() { return test_sstable_scan_non_overlapping(framework); });
    framework.run("test_sstable_scan_large", [&]() { return test_sstable_scan_large(framework); });
    framework.run("test_sstable_scan_includes_tombstones", [&]() { return test_sstable_scan_includes_tombstones(framework); });

    // Engine
    framework.run("test_engine_scan_basic", [&]() { return test_engine_scan_basic(framework); });
    framework.run("test_engine_scan_filters_tombstones", [&]() { return test_engine_scan_filters_tombstones(framework); });
    framework.run("test_engine_scan_after_flush", [&]() { return test_engine_scan_after_flush(framework); });
    framework.run("test_engine_scan_memtable_overrides_sstable", [&]() { return test_engine_scan_memtable_overrides_sstable(framework); });
    framework.run("test_engine_scan_delete_overrides_sstable", [&]() { return test_engine_scan_delete_overrides_sstable(framework); });
    framework.run("test_engine_scan_empty_range", [&]() { return test_engine_scan_empty_range(framework); });
    framework.run("test_engine_scan_across_multiple_flushes", [&]() { return test_engine_scan_across_multiple_flushes(framework); });
    framework.run("test_engine_scan_single_key_boundary", [&]() { return test_engine_scan_single_key_boundary(framework); });

    std::cout << "========================================" << std::endl;
}
