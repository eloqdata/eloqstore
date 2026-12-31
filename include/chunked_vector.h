#pragma once

#include <algorithm>
#include <bit>
#include <cassert>
#include <chrono>
#include <compare>
#include <cstddef>
#include <iterator>
#include <memory>
#include <new>
#include <type_traits>
#include <utility>
#include <vector>

namespace eloqstore
{
/**
 * @brief A sequence of elements kept in chunks of a fixed size.
 *
 * For sequences that can become very long, such as the entries of a batch
 * write. One array for all elements is megabytes large; freeing such a block
 * can hold a thread, and keeping it for the next use pins the memory of the
 * longest sequence ever seen. Here no allocation grows with the sequence:
 * elements live in chunks of kChunkElements, and the only thing that grows is
 * a table with one pointer per chunk. An element never moves once it is
 * added.
 *
 * clear() keeps up to KeptChunks() chunks for the next use and frees the
 * others, so an object that is used again does not allocate for an ordinary
 * sequence and does not hold on to the memory of a long one.
 *
 * Removing the elements takes time in proportion to their number. A thread
 * that must not be held clears with ClearFor() or PopChunk(), a chunk at a
 * time, and does its other work in between.
 *
 * Used like a std::vector: emplace_back(), operator[], size(), iteration, and
 * random access iterators that std::sort and std::lower_bound accept.
 *
 * @tparam T The element type.
 * @tparam ChunkBytes The largest size of a chunk in bytes. A chunk holds the
 * largest power of two of elements that fits, so that an index is split into
 * chunk and position with a shift and a mask. A chunk is the least memory a
 * sequence takes and the step in which ClearFor() works, so the default is
 * small: the shortest sequence costs 64 KB at most, and one chunk of write
 * entries is cleared in a few microseconds.
 */
template <typename T, size_t ChunkBytes = 64 * 1024>
class ChunkedVector
{
    static_assert(ChunkBytes >= sizeof(T), "a chunk holds at least one T");

public:
    /** Elements per chunk. */
    static constexpr size_t kChunkElements =
        std::bit_floor(ChunkBytes / sizeof(T));
    /** How many chunks clear() keeps unless SetKeptChunks() says otherwise. */
    static constexpr size_t kDefaultKeptChunks = 4;

    template <bool Const>
    class Iterator
    {
    public:
        using iterator_category = std::random_access_iterator_tag;
        using iterator_concept = std::random_access_iterator_tag;
        using value_type = T;
        using difference_type = std::ptrdiff_t;
        using reference = std::conditional_t<Const, const T &, T &>;
        using pointer = std::conditional_t<Const, const T *, T *>;
        using Vector =
            std::conditional_t<Const, const ChunkedVector, ChunkedVector>;

        Iterator() = default;
        Iterator(Vector *vector, size_t index) : vector_(vector), index_(index)
        {
        }
        /** @brief A const iterator from a mutable one. */
        template <bool OtherConst>
            requires(Const && !OtherConst)
        Iterator(const Iterator<OtherConst> &other)  // NOLINT(runtime/explicit)
            : vector_(other.vector_), index_(other.index_)
        {
        }

        reference operator*() const
        {
            return (*vector_)[index_];
        }
        pointer operator->() const
        {
            return &(*vector_)[index_];
        }
        reference operator[](difference_type n) const
        {
            return (*vector_)[index_ + n];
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

        Vector *vector_{nullptr};
        size_t index_{0};
    };

    using value_type = T;
    using iterator = Iterator<false>;
    using const_iterator = Iterator<true>;

    ChunkedVector() = default;
    ChunkedVector(const ChunkedVector &) = delete;
    ChunkedVector &operator=(const ChunkedVector &) = delete;

    ChunkedVector(ChunkedVector &&other) noexcept
        : chunks_(std::move(other.chunks_)),
          size_(other.size_),
          kept_chunks_(other.kept_chunks_)
    {
        other.chunks_.clear();
        other.size_ = 0;
    }

    ChunkedVector &operator=(ChunkedVector &&other) noexcept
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

    ~ChunkedVector()
    {
        Destroy();
    }

    /**
     * @brief Adds an element at the end.
     * @param args What a T is made from; nothing for an element whose fields
     * the caller sets.
     * @return The new element.
     */
    template <typename... Args>
    T &emplace_back(Args &&...args)
    {
        const size_t chunk = size_ / kChunkElements;
        if (chunk == chunks_.size())
        {
            // Room in the table first, so that adding the chunk to it cannot
            // throw and lose the chunk.
            if (chunks_.size() == chunks_.capacity())
            {
                chunks_.reserve(std::max<size_t>(8, chunks_.capacity() * 2));
            }
            chunks_.push_back(static_cast<T *>(::operator new(
                kChunkElements * sizeof(T), std::align_val_t(alignof(T)))));
        }
        T *element = std::construct_at(chunks_[chunk] + size_ % kChunkElements,
                                       std::forward<Args>(args)...);
        ++size_;
        return *element;
    }

    void push_back(T &&element)
    {
        emplace_back(std::move(element));
    }

    /**
     * @brief Removes the last element. A chunk that becomes empty is freed
     * unless it is one of the first KeptChunks().
     */
    void pop_back()
    {
        assert(size_ > 0);
        --size_;
        std::destroy_at(chunks_[size_ / kChunkElements] +
                        size_ % kChunkElements);
        if (size_ % kChunkElements == 0)
        {
            TrimChunks(size_ / kChunkElements);
        }
    }

    /**
     * @brief Removes the elements of the last chunk that has any, and frees
     * that chunk unless it is one of the first KeptChunks(). Without
     * elements it only frees the chunks that are not to be kept.
     *
     * The step for a caller that clears a long sequence between other work
     * and decides itself when to pause.
     *
     * @return How many elements are left.
     */
    size_t PopChunk()
    {
        if (size_ == 0)
        {
            TrimChunks(0);
            return 0;
        }
        const size_t chunk = (size_ - 1) / kChunkElements;
        std::destroy_n(chunks_[chunk], size_ - chunk * kChunkElements);
        size_ = chunk * kChunkElements;
        TrimChunks(chunk);
        return size_;
    }

    /**
     * @brief Removes elements from the end, a chunk at a time, until none is
     * left or the given time has passed. Chunks are freed as in clear().
     *
     * For a thread that must not be held: it calls this, does its other work
     * (or yields), and calls again until the result is true. A step removes
     * the elements of one chunk and frees it unless it is kept, or frees one
     * chunk that was empty already. The time is looked at after each step, so
     * a call can run over by the time one step takes, and always does at
     * least one.
     *
     * @param budget How long the call may take.
     * @return Whether it is done: no elements are left, and no chunks but the
     * kept ones.
     */
    template <typename Rep, typename Period>
    bool ClearFor(std::chrono::duration<Rep, Period> budget)
    {
        const auto deadline = std::chrono::steady_clock::now() + budget;
        for (;;)
        {
            if (!FreeLastUnusedChunk() && size_ != 0)
            {
                const size_t chunk = (size_ - 1) / kChunkElements;
                std::destroy_n(chunks_[chunk], size_ - chunk * kChunkElements);
                size_ = chunk * kChunkElements;
                FreeLastUnusedChunk();
            }
            if (size_ == 0 && chunks_.size() <= kept_chunks_)
            {
                return true;
            }
            if (std::chrono::steady_clock::now() >= deadline)
            {
                return false;
            }
        }
    }

    /**
     * @brief Removes all elements at once, keeps up to KeptChunks() chunks
     * and frees the others.
     * @note Takes time in proportion to size(); see ClearFor().
     */
    void clear()
    {
        while (PopChunk() != 0)
        {
        }
    }

    T &operator[](size_t index)
    {
        assert(index < size_);
        return chunks_[index / kChunkElements][index % kChunkElements];
    }

    const T &operator[](size_t index) const
    {
        assert(index < size_);
        return chunks_[index / kChunkElements][index % kChunkElements];
    }

    T &back()
    {
        return (*this)[size_ - 1];
    }

    const T &back() const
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

    /**
     * @return How many chunks clear(), ClearFor(), PopChunk() and pop_back()
     * leave allocated.
     */
    size_t KeptChunks() const
    {
        return kept_chunks_;
    }

    /**
     * @brief Sets how many chunks clear(), ClearFor(), PopChunk() and
     * pop_back() leave allocated.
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
     * @param used_chunks How many chunks hold elements.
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

    /**
     * @brief Frees the last chunk if it holds no elements and is not to be
     * kept.
     * @return Whether a chunk was freed.
     */
    bool FreeLastUnusedChunk()
    {
        const size_t used = (size_ + kChunkElements - 1) / kChunkElements;
        if (chunks_.size() <= std::max(used, kept_chunks_))
        {
            return false;
        }
        FreeChunk(chunks_.back());
        chunks_.pop_back();
        return true;
    }

    /** @brief Removes all elements and frees every chunk. */
    void Destroy()
    {
        const size_t kept = kept_chunks_;
        kept_chunks_ = 0;
        clear();
        kept_chunks_ = kept;
    }

    static void FreeChunk(T *chunk)
    {
        ::operator delete(chunk, std::align_val_t(alignof(T)));
    }

    /** The chunks, in order; each has room for kChunkElements elements. */
    std::vector<T *> chunks_;
    /** How many elements there are; they fill the chunks from the first on. */
    size_t size_{0};
    /** See KeptChunks(). */
    size_t kept_chunks_{kDefaultKeptChunks};
};
}  // namespace eloqstore
