#pragma once

#include <algorithm>
#include <cassert>
#include <compare>
#include <cstddef>
#include <iterator>
#include <memory>
#include <new>
#include <type_traits>
#include <utility>
#include <vector>

#include "types.h"

namespace eloqstore
{
/**
 * @brief The entries of a batch write, kept in chunks of a fixed size.
 *
 * A batch can have tens of thousands of entries. One array for all of them is
 * megabytes large; freeing such a block can hold a thread, and keeping it for
 * the next batch pins the memory of the largest batch ever seen. Here no
 * allocation grows with the batch: entries live in chunks of kChunkEntries,
 * and the only thing that grows is a table with one pointer per chunk.
 *
 * clear() keeps up to KeptChunks() chunks for the next batch and frees the
 * others, so a request that is used again does not allocate for an ordinary
 * batch and does not hold on to the memory of a large one.
 *
 * Used like a std::vector: emplace_back(), operator[], size(), iteration, and
 * random access iterators that std::sort and std::lower_bound accept.
 */
class WriteEntryList
{
public:
    /** Entries per chunk. A chunk is one allocation of about 57 KB. */
    static constexpr size_t kChunkEntries = 512;
    /** How many chunks clear() keeps unless SetKeptChunks() says otherwise. */
    static constexpr size_t kDefaultKeptChunks = 4;

    template <bool Const>
    class Iterator
    {
    public:
        using iterator_category = std::random_access_iterator_tag;
        using iterator_concept = std::random_access_iterator_tag;
        using value_type = WriteDataEntry;
        using difference_type = std::ptrdiff_t;
        using reference =
            std::conditional_t<Const, const WriteDataEntry &, WriteDataEntry &>;
        using pointer =
            std::conditional_t<Const, const WriteDataEntry *, WriteDataEntry *>;
        using List =
            std::conditional_t<Const, const WriteEntryList, WriteEntryList>;

        Iterator() = default;
        Iterator(List *list, size_t index) : list_(list), index_(index)
        {
        }
        /** @brief A const iterator from a mutable one. */
        template <bool OtherConst>
            requires(Const && !OtherConst)
        Iterator(const Iterator<OtherConst> &other)  // NOLINT(runtime/explicit)
            : list_(other.list_), index_(other.index_)
        {
        }

        reference operator*() const
        {
            return (*list_)[index_];
        }
        pointer operator->() const
        {
            return &(*list_)[index_];
        }
        reference operator[](difference_type n) const
        {
            return (*list_)[index_ + n];
        }
        Iterator &operator++()
        {
            ++index_;
            return *this;
        }
        Iterator operator++(int)
        {
            Iterator old = *this;
            ++index_;
            return old;
        }
        Iterator &operator--()
        {
            --index_;
            return *this;
        }
        Iterator operator--(int)
        {
            Iterator old = *this;
            --index_;
            return old;
        }
        Iterator &operator+=(difference_type n)
        {
            index_ += n;
            return *this;
        }
        Iterator &operator-=(difference_type n)
        {
            index_ -= n;
            return *this;
        }
        friend Iterator operator+(Iterator it, difference_type n)
        {
            return it += n;
        }
        friend Iterator operator+(difference_type n, Iterator it)
        {
            return it += n;
        }
        friend Iterator operator-(Iterator it, difference_type n)
        {
            return it -= n;
        }
        friend difference_type operator-(const Iterator &lhs,
                                         const Iterator &rhs)
        {
            return static_cast<difference_type>(lhs.index_) -
                   static_cast<difference_type>(rhs.index_);
        }
        friend bool operator==(const Iterator &lhs, const Iterator &rhs)
        {
            return lhs.index_ == rhs.index_;
        }
        friend auto operator<=>(const Iterator &lhs, const Iterator &rhs)
        {
            return lhs.index_ <=> rhs.index_;
        }

    private:
        template <bool>
        friend class Iterator;

        List *list_{nullptr};
        size_t index_{0};
    };

    using value_type = WriteDataEntry;
    using iterator = Iterator<false>;
    using const_iterator = Iterator<true>;

    WriteEntryList() = default;
    WriteEntryList(const WriteEntryList &) = delete;
    WriteEntryList &operator=(const WriteEntryList &) = delete;

    WriteEntryList(WriteEntryList &&other) noexcept
        : chunks_(std::move(other.chunks_)),
          size_(other.size_),
          kept_chunks_(other.kept_chunks_)
    {
        other.chunks_.clear();
        other.size_ = 0;
    }

    WriteEntryList &operator=(WriteEntryList &&other) noexcept
    {
        if (this != &other)
        {
            Destroy();
            chunks_ = std::move(other.chunks_);
            size_ = other.size_;
            kept_chunks_ = other.kept_chunks_;
            other.chunks_.clear();
            other.size_ = 0;
        }
        return *this;
    }

    ~WriteEntryList()
    {
        Destroy();
    }

    /**
     * @brief Adds an entry at the end.
     * @param args What a WriteDataEntry is made from; nothing for an entry
     * whose fields the caller sets.
     * @return The new entry.
     */
    template <typename... Args>
    WriteDataEntry &emplace_back(Args &&...args)
    {
        const size_t chunk = size_ / kChunkEntries;
        if (chunk == chunks_.size())
        {
            // Room in the table first, so that adding the chunk to it cannot
            // throw and lose the chunk.
            if (chunks_.size() == chunks_.capacity())
            {
                chunks_.reserve(std::max<size_t>(8, chunks_.capacity() * 2));
            }
            chunks_.push_back(static_cast<WriteDataEntry *>(
                ::operator new(kChunkEntries * sizeof(WriteDataEntry),
                               std::align_val_t(alignof(WriteDataEntry)))));
        }
        WriteDataEntry *entry =
            std::construct_at(chunks_[chunk] + size_ % kChunkEntries,
                              std::forward<Args>(args)...);
        ++size_;
        return *entry;
    }

    void push_back(WriteDataEntry &&entry)
    {
        emplace_back(std::move(entry));
    }

    /**
     * @brief Removes the last entry. A chunk that becomes empty is freed
     * unless it is one of the first KeptChunks().
     */
    void pop_back()
    {
        assert(size_ > 0);
        --size_;
        std::destroy_at(chunks_[size_ / kChunkEntries] + size_ % kChunkEntries);
        if (size_ % kChunkEntries == 0)
        {
            TrimChunks((size_ / kChunkEntries));
        }
    }

    /**
     * @brief Removes all entries, keeps up to KeptChunks() chunks and frees
     * the others.
     */
    void clear()
    {
        for (size_t i = 0; i < size_; ++i)
        {
            std::destroy_at(chunks_[i / kChunkEntries] + i % kChunkEntries);
        }
        size_ = 0;
        TrimChunks(0);
    }

    WriteDataEntry &operator[](size_t index)
    {
        assert(index < size_);
        return chunks_[index / kChunkEntries][index % kChunkEntries];
    }

    const WriteDataEntry &operator[](size_t index) const
    {
        assert(index < size_);
        return chunks_[index / kChunkEntries][index % kChunkEntries];
    }

    WriteDataEntry &back()
    {
        return (*this)[size_ - 1];
    }

    size_t size() const
    {
        return size_;
    }

    bool empty() const
    {
        return size_ == 0;
    }

    iterator begin()
    {
        return iterator(this, 0);
    }
    iterator end()
    {
        return iterator(this, size_);
    }
    const_iterator begin() const
    {
        return const_iterator(this, 0);
    }
    const_iterator end() const
    {
        return const_iterator(this, size_);
    }

    /** @return How many chunks clear() and pop_back() leave allocated. */
    size_t KeptChunks() const
    {
        return kept_chunks_;
    }

    /**
     * @brief Sets how many chunks clear() and pop_back() leave allocated.
     * @param kept_chunks The number; 0 to keep none.
     */
    void SetKeptChunks(size_t kept_chunks)
    {
        kept_chunks_ = kept_chunks;
    }

    /** @return How many chunks are allocated now. */
    size_t AllocatedChunks() const
    {
        return chunks_.size();
    }

private:
    /**
     * @brief Frees the chunks that are neither in use nor to be kept.
     * @param used_chunks How many chunks hold entries.
     */
    void TrimChunks(size_t used_chunks)
    {
        const size_t keep = std::max(used_chunks, kept_chunks_);
        while (chunks_.size() > keep)
        {
            FreeChunk(chunks_.back());
            chunks_.pop_back();
        }
    }

    /** @brief Removes all entries and frees every chunk. */
    void Destroy()
    {
        const size_t kept = kept_chunks_;
        kept_chunks_ = 0;
        clear();
        kept_chunks_ = kept;
    }

    static void FreeChunk(WriteDataEntry *chunk)
    {
        ::operator delete(chunk, std::align_val_t(alignof(WriteDataEntry)));
    }

    /** The chunks, in order; each has room for kChunkEntries entries. */
    std::vector<WriteDataEntry *> chunks_;
    /** How many entries there are; they fill the chunks from the first on. */
    size_t size_{0};
    /** See KeptChunks(). */
    size_t kept_chunks_{kDefaultKeptChunks};
};
}  // namespace eloqstore
