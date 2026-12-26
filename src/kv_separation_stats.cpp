#include "kv_separation_stats.h"

#include <array>

namespace eloqstore
{
namespace
{
/// Export names of the fields, in the order of KvSeparationStats::Field.
constexpr std::array<std::string_view, KvSeparationStats::kFieldCount>
    field_names = {
        "key_page_hits_write",
        "key_page_misses_write",
        "key_page_hits_read",
        "key_page_misses_read",
        "key_page_hits_gc",
        "key_page_misses_gc",
        "write_page_reads_key",
        "write_page_reads_index",
        "write_page_reads_other",
        "upload_prefix_reads_data",
        "upload_prefix_bytes_data",
        "upload_prefix_reads_value",
        "upload_prefix_bytes_value",
        "value_read_requests_point",
        "value_read_pages_point",
        "value_read_splits_point",
        "value_read_requests_scan",
        "value_read_pages_scan",
        "value_read_splits_scan",
        "value_read_requests_gc",
        "value_read_pages_gc",
        "value_read_splits_gc",
        "value_read_requests_other",
        "value_read_pages_other",
        "value_read_splits_other",
        "overflow_values_written",
        "overflow_continuation_pages",
        "overflow_values_crossing_file",
        "value_bytes_written",
        "value_file_bytes",
        "value_live_bytes",
        "value_gc_rounds",
        "value_gc_round_us",
        "value_gc_victims",
        "value_gc_rounds_ended_early",
        "value_gc_unreconciled",
        "value_gc_entries_relocated",
        "value_gc_key_pages_rewritten",
        "value_gc_bytes_read",
        "value_gc_bytes_read_outside",
        "value_gc_reclaimed_bytes",
        "value_gc_relocated_bytes",
        "value_gc_key_page_bytes",
        "mapped_gc_files",
        "mapped_gc_key_pages_cached",
        "mapped_gc_index_pages_cached",
        "mapped_gc_key_pages_read",
        "mapped_gc_index_pages_read",
        "mapped_gc_other_pages_read",
        "value_files_dead",
        "value_files_deleted",
        "value_file_bytes_deleted",
        "file_gc_passes",
        "file_gc_passes_compaction",
        "file_gc_requests_dead_files",
        "scan_entries_returned",
        "key_pages_merged",
        "key_pages_evened",
        "key_log_parts",
        "key_log_bytes",
        "key_log_write_backs",
        "key_log_pages_written_back",
        "key_log_no_room",
        "unwritten_page_bytes",
};

/**
 * @brief Whether every field has a name: the array is sized by kFieldCount,
 * so a field added without one leaves an empty string at the end.
 * @return true if no name is empty.
 */
constexpr bool AllFieldsNamed()
{
    for (std::string_view name : field_names)
    {
        if (name.empty())
        {
            return false;
        }
    }
    return true;
}
static_assert(AllFieldsNamed(), "a KvSeparationStats field has no name");
}  // namespace

std::string_view KvSeparationStats::Name(Field field)
{
    return field < kFieldCount ? field_names[field] : std::string_view{};
}

}  // namespace eloqstore
