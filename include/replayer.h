#pragma once

#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "async_io_manager.h"
#include "error.h"
#include "storage/page_mapper.h"

namespace eloqstore
{
class Replayer
{
public:
    Replayer(const KvOptions *opts);
    KvError Replay(ManifestFile *file);
    std::unique_ptr<PageMapper> GetMapper(PageManager *idx_mgr,
                                          const TableIdent *tbl_ident,
                                          uint64_t expect_term = 0);
    std::unique_ptr<PageMapper> GetSegmentMapper(PageManager *idx_mgr,
                                                 const TableIdent *tbl_ident,
                                                 uint64_t expect_term = 0);

    bool corrupted_log_found_{false};
    PageId root_;
    PageId ttl_root_;
    MappingSnapshot::MappingTbl mapping_tbl_;
    FilePageId max_fp_id_;
    MappingSnapshot::MappingTbl segment_mapping_tbl_;
    FilePageId max_segment_fp_id_{0};
    uint64_t file_size_before_corrupted_log_;
    uint64_t file_size_;
    std::string dict_bytes_;
    BranchManifestMetadata branch_metadata_;

private:
    KvError ParseNextRecord(ManifestFile *file);
    /**
     * @brief Rebuild the state from the payload of a snapshot record.
     * @param snapshot The payload of the manifest's first record.
     * @return NoError, or UnsupportedFormat when the payload holds bytes
     * after the last section this binary knows (see RejectUnknownContent in
     * replayer.cpp).
     */
    KvError DeserializeSnapshot(std::string_view snapshot);
    /**
     * @brief Apply the log record in payload_ to the state.
     * @return NoError, or UnsupportedFormat when the record holds bytes
     * after the last section this binary knows.
     */
    KvError ReplayLog();

    const KvOptions *opts_;
    std::string log_buf_;
    std::string_view payload_;
};
}  // namespace eloqstore
