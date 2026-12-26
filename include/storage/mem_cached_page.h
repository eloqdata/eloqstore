#pragma once

#include <glog/logging.h>

#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <string>
#include <string_view>

#include "coding.h"
#include "comparator.h"
#include "kv_options.h"
#include "storage/page.h"
#include "tasks/task.h"
#include "types.h"

namespace eloqstore
{
class PageManager;
class MappingSnapshot;
struct TableIdent;

class MemCachedPage
{
public:
    class Handle
    {
    public:
        Handle() = default;
        explicit Handle(MemCachedPage *page)
        {
            Reset(page);
        }

        Handle(const Handle &) = delete;
        Handle &operator=(const Handle &) = delete;

        Handle(Handle &&other) noexcept : page_(other.page_)
        {
            other.page_ = nullptr;
        }
        Handle &operator=(Handle &&other) noexcept
        {
            if (this != &other)
            {
                Reset();
                page_ = other.page_;
                other.page_ = nullptr;
            }
            return *this;
        }

        ~Handle()
        {
            Reset();
        }

        void Reset(MemCachedPage *page = nullptr)
        {
            if (page_ != nullptr)
            {
                page_->Unpin();
            }
            page_ = page;
            if (page_ != nullptr)
            {
                page_->Pin();
            }
        }

        MemCachedPage *Get() const
        {
            return page_;
        }

        MemCachedPage *operator->() const
        {
            return page_;
        }

        explicit operator bool() const
        {
            return page_ != nullptr;
        }

        // Detach the pinned page from this Handle without unpinning. The
        // caller is responsible for calling Unpin() on the returned pointer
        // when done.
        MemCachedPage *Release()
        {
            MemCachedPage *p = page_;
            page_ = nullptr;
            return p;
        }

    private:
        MemCachedPage *page_{nullptr};
    };

    static size_t const max_page_size = 1 << 16;
    static uint16_t const page_size_offset = page_type_offset + sizeof(uint8_t);
    static uint16_t const leftmost_ptr_offset =
        page_size_offset + sizeof(uint16_t);

    explicit MemCachedPage(bool alloc = true) : page_(alloc) {};
    uint16_t ContentLength() const;
    uint16_t RestartNum() const;

    char *PagePtr() const
    {
        return page_.Ptr();
    }

    void Deque();
    MemCachedPage *DequeNext();
    void EnqueNext(MemCachedPage *new_page);

    bool IsPointingToLeaf() const;

    void Pin()
    {
        ++ref_cnt_;
    }

    void Unpin()
    {
        CHECK_GT(ref_cnt_, 0);
        --ref_cnt_;
    }

    bool IsPinned() const
    {
        return ref_cnt_ > 0;
    }

    /**
     * @brief Whether the page is on no list and has no content to read yet:
     * a page being loaded or being filled. An unwritten page is on no list
     * either, but its content is complete.
     */
    bool IsDetached() const
    {
        return prev_ == nullptr && next_ == nullptr && !unwritten_;
    }

    /**
     * @brief Whether the page exists in memory only (see docs/design/
     * key_log.md). It cannot be evicted: the mapping snapshots that refer to
     * it hold it.
     */
    bool IsUnwritten() const
    {
        return unwritten_;
    }

    PageId GetPageId() const
    {
        return page_id_;
    }

    FilePageId GetFilePageId() const
    {
        return file_page_id_;
    }

    void SetPageId(PageId page_id)
    {
        page_id_ = page_id;
    }

    void SetFilePageId(FilePageId file_page_id)
    {
        file_page_id_ = file_page_id;
    }

    bool IsPageIdValid() const
    {
        return page_id_ < MaxPageId;
    }

    /**
     * @brief Encode the page to a human readable string , used for debugging.
     */
    std::string String(const KvOptions *opts) const;

    bool IsRegistered() const
    {
        return page_.IsRegistered();
    }

    // Replace this cached page's buffer. Used by writers that build a data
    // page in a transient Page and then promote it into the cache by routing
    // the write through WriteTask::WritePage(MemCachedPage::Handle &).
    void SetPage(Page p)
    {
        page_ = std::move(p);
    }

    void SetError(KvError err)
    {
        err_ = err;
    }

    KvError Error() const
    {
        return err_;
    }

private:
    /**
     * @brief The page ID is 0, if the page is newly created in memory and has
     * not been flushed to storage.
     *
     */
    PageId page_id_{MaxPageId};
    /**
     * @brief Number of concurrent tasks that have pinned the page. A page is
     * pinned when a read/write task is traversing down the tree. A pinned page
     * cannot be evicted.
     *
     */
    uint32_t ref_cnt_{0};
    FilePageId file_page_id_{MaxFilePageId};
    Page page_;

    /**
     * @brief The error of the page.
     * If the page is not loaded, the error is KvError::NoError.
     * If the page is loaded, the error is the error of loading the page.
     * If the page is not KvError::NoError, the page will be freed on no
     * reference to it.
     */
    KvError err_{KvError::NoError};

    WaitingZone waiting_;

    /**
     * @brief A doubly-linked list of in-memory pages for cache replacement. An
     * in-memory page is either in the active list or in the free list.
     *
     */
    MemCachedPage *next_{nullptr};
    MemCachedPage *prev_{nullptr};
    const TableIdent *tbl_ident_{nullptr};
    /// See IsUnwritten().
    bool unwritten_{false};
    /// Mapping snapshots that hold the page, each with one pin
    /// (MappingSnapshot::held_pages_).
    uint32_t holders_{0};
    friend class PageManager;
};

class IndexPageIter
{
public:
    using uptr = std::unique_ptr<IndexPageIter>;

    IndexPageIter() = delete;
    IndexPageIter(const MemCachedPage::Handle &handle, const KvOptions *opts);
    IndexPageIter(std::string_view page_view, const KvOptions *opts);

    bool HasNext() const
    {
        return curr_offset_ < restart_offset_;
    }

    bool Next()
    {
        return ParseNextKey();
    }

    void Seek(std::string_view key);

    void PeekNextKey(std::string &key) const;

    std::string_view Key() const
    {
        return {key_.data(), key_.size()};
    }

    PageId GetPageId() const
    {
        return page_id_;
    }

    void SeekToRestart(uint16_t restart_idx)
    {
        curr_restart_idx_ = restart_idx;
        curr_offset_ = RestartOffset(restart_idx);
        key_.clear();
        page_id_ = MaxPageId;
    }

private:
    uint16_t RestartOffset(uint16_t restart_idx) const
    {
        assert(restart_idx < restart_num_);
        return DecodeFixed16(page_.data() + restart_offset_ +
                             restart_idx * sizeof(uint16_t));
    }

    bool ParseNextKey();
    void Invalidate();

    static const char *DecodeEntry(const char *ptr,
                                   const char *limit,
                                   uint32_t *shared,
                                   uint32_t *non_shared);

    const Comparator *const comparator_;
    std::string_view const page_;

public:
    uint16_t const restart_num_;

private:
    uint16_t const restart_offset_;

    uint16_t curr_offset_{MemCachedPage::leftmost_ptr_offset};
    uint16_t curr_restart_idx_{0};

    std::string key_;
    PageId page_id_{MaxPageId};
};
}  // namespace eloqstore
