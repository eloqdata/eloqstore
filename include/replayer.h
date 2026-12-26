#pragma once

#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "async_io_manager.h"
#include "error.h"
#include "storage/data_stream.h"
#include "storage/key_log.h"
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
    /**
     * @brief Take the data stream rebuilt from the manifest.
     * @param expect_term The process term. In cloud and standby modes, when
     * it differs from the manifest's term, the stream leaves its tail file,
     * as the page allocators do.
     * @return The stream of a partition in the separated layout, or null for
     * a classic partition.
     */
    std::unique_ptr<DataStream> GetDataStream(uint64_t expect_term = 0);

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
    /// Data stream of a partition in the separated layout; null if classic.
    std::unique_ptr<DataStream> data_stream_;
    /**
     * @brief The partition's key log (docs/design/key_log.md). When it is not
     * empty, the mapping and the roots are those of the tree the log applies
     * to, and the partition's content is that tree with the log applied.
     */
    KeyLog key_log_;

private:
    /**
     * @brief Copy the value-file maxima a manifest record carries into the
     * branch file ranges replayed from the same record.
     * @param value_maxima One maximum per branch range, in range order.
     */
    void ApplyValueMaxima(const std::vector<FileId> &value_maxima);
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
