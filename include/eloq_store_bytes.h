#pragma once

#include <cassert>
#include <compare>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <string>
#include <string_view>

namespace eloqstore
{
/**
 * @brief The bytes of a key or of a value that pass between a caller and
 * EloqStore: owned by the object, or borrowed. 24 bytes.
 *
 * Owned bytes of up to kInlineCapacity bytes are kept inside the object, longer
 * ones in a heap block. Borrowed bytes are not copied: the object keeps a
 * pointer and a length, and whoever lent the bytes keeps them valid and
 * unchanged for as long as the object is used.
 *
 * A write entry (WriteDataEntry) holds its key and value in this form. There
 * the caller keeps borrowed bytes valid until the request that carries the
 * entry has completed (its callback has run, or ExecSync has returned); an
 * entry that EloqStore builds itself owns its bytes.
 *
 * Reads like a std::string_view. A std::string given to it is copied; a view is
 * taken only through Borrow(), so that no borrow happens by accident.
 */
class EloqStoreBytes
{
public:
    /** The longest owned bytes that need no heap block. */
    static constexpr size_t kInlineCapacity = 23;

    EloqStoreBytes() = default;

    /**
     * @brief Copies a string.
     * @param owned The bytes.
     */
    EloqStoreBytes(const std::string &owned)  // NOLINT(runtime/explicit)
    {
        CopyFrom(owned);
    }

    /**
     * @brief Copies a C string.
     * @param owned The bytes, ending at the first NUL.
     */
    EloqStoreBytes(const char *owned)  // NOLINT(runtime/explicit)
    {
        CopyFrom(std::string_view(owned));
    }

    EloqStoreBytes(const EloqStoreBytes &other)
    {
        if (other.Kind() == kHeap)
        {
            CopyFrom(other.View());
        }
        else
        {
            TakeRaw(other);
        }
    }

    EloqStoreBytes(EloqStoreBytes &&other) noexcept
    {
        TakeRaw(other);
        other.tag_ = 0;
    }

    EloqStoreBytes &operator=(const EloqStoreBytes &other)
    {
        if (this != &other)
        {
            if (other.Kind() == kHeap)
            {
                CopyFrom(other.View());
            }
            else
            {
                Release();
                TakeRaw(other);
            }
        }
        return *this;
    }

    EloqStoreBytes &operator=(EloqStoreBytes &&other) noexcept
    {
        if (this != &other)
        {
            Release();
            TakeRaw(other);
            other.tag_ = 0;
        }
        return *this;
    }

    ~EloqStoreBytes()
    {
        Release();
    }

    /**
     * @brief Makes bytes that the entry owns.
     * @param bytes The bytes to copy.
     * @return The copy.
     */
    static EloqStoreBytes Copy(std::string_view bytes)
    {
        EloqStoreBytes copy;
        copy.CopyFrom(bytes);
        return copy;
    }

    /**
     * @brief Points at bytes that the caller keeps.
     * @param bytes The bytes. They must stay valid and unchanged until the
     * request that carries the entry has completed.
     * @return Bytes that own nothing.
     */
    static EloqStoreBytes Borrow(std::string_view bytes)
    {
        EloqStoreBytes borrowed;
        borrowed.tag_ = kBorrowed;
        borrowed.SetPointer(bytes.data());
        borrowed.SetLongSize(bytes.size());
        return borrowed;
    }

    /** @return Whether the bytes belong to the caller (Borrow()). */
    bool IsBorrowed() const
    {
        return Kind() == kBorrowed;
    }

    /** @return The bytes. */
    std::string_view View() const
    {
        return Kind() == kInline ? std::string_view(rest_, tag_ >> kKindBits)
                                 : std::string_view(Pointer(), LongSize());
    }

    operator std::string_view() const  // NOLINT(runtime/explicit)
    {
        return View();
    }

    /** @return A copy of the bytes. */
    std::string ToString() const
    {
        return std::string(View());
    }

    const char *data() const
    {
        return View().data();
    }

    size_t size() const
    {
        return View().size();
    }

    bool empty() const
    {
        return size() == 0;
    }

    /**
     * @brief Makes room for owned bytes that the caller fills in, in place of
     * what the object held.
     * @param size How many bytes.
     * @return Where to write them. They are not initialized.
     */
    char *ResizeOwned(size_t size)
    {
        Release();
        if (size <= kInlineCapacity)
        {
            tag_ = static_cast<uint8_t>(size << kKindBits);
            return rest_;
        }
        char *block = new char[size];
        tag_ = kHeap;
        SetPointer(block);
        SetLongSize(size);
        return block;
    }

    /**
     * @brief The owned bytes, for a caller that changes them in place.
     * @return Where they are.
     * @warning Not for borrowed bytes: those belong to the caller.
     */
    char *MutableData()
    {
        assert(Kind() != kBorrowed);
        return Kind() == kInline ? rest_ : const_cast<char *>(Pointer());
    }

    /** @brief Drops the bytes; a heap block is freed. */
    void clear()
    {
        Release();
    }

    template <typename T>
        requires std::convertible_to<const T &, std::string_view>
    friend bool operator==(const EloqStoreBytes &lhs, const T &rhs)
    {
        return lhs.View() == std::string_view(rhs);
    }

    template <typename T>
        requires std::convertible_to<const T &, std::string_view>
    friend auto operator<=>(const EloqStoreBytes &lhs, const T &rhs)
    {
        return lhs.View() <=> std::string_view(rhs);
    }

private:
    /** How many low bits of tag_ say where the bytes are. */
    static constexpr unsigned kKindBits = 2;
    static constexpr uint8_t kInline = 0;  ///< In rest_; tag_ >> 2 is the size.
    static constexpr uint8_t kHeap = 1;    ///< In a block that this owns.
    static constexpr uint8_t kBorrowed = 2;  ///< In the caller's memory.
    /** Where rest_ holds the pointer and the size of kHeap and kBorrowed. */
    static constexpr size_t kPointerAt = 7;
    static constexpr size_t kSizeAt = 15;

    uint8_t Kind() const
    {
        return tag_ & ((1u << kKindBits) - 1);
    }

    const char *Pointer() const
    {
        const char *pointer;
        std::memcpy(&pointer, rest_ + kPointerAt, sizeof(pointer));
        return pointer;
    }

    void SetPointer(const char *pointer)
    {
        std::memcpy(rest_ + kPointerAt, &pointer, sizeof(pointer));
    }

    size_t LongSize() const
    {
        uint64_t size;
        std::memcpy(&size, rest_ + kSizeAt, sizeof(size));
        return size;
    }

    void SetLongSize(size_t size)
    {
        const uint64_t wide = size;
        std::memcpy(rest_ + kSizeAt, &wide, sizeof(wide));
    }

    /** @brief Frees a heap block and leaves the object empty. */
    void Release()
    {
        if (Kind() == kHeap)
        {
            delete[] Pointer();
        }
        tag_ = 0;
    }

    /** @brief Replaces what the object holds by a copy of the bytes. */
    void CopyFrom(std::string_view bytes)
    {
        char *to = ResizeOwned(bytes.size());
        if (!bytes.empty())
        {
            std::memcpy(to, bytes.data(), bytes.size());
        }
    }

    /**
     * @brief Takes over the other object's representation, heap block
     * included. The caller has released this object's own block and makes sure
     * that only one of the two frees the block.
     */
    void TakeRaw(const EloqStoreBytes &other)
    {
        tag_ = other.tag_;
        std::memcpy(rest_, other.rest_, sizeof(rest_));
    }

    /** The kind in the low bits; for kInline the size above them. */
    uint8_t tag_{0};
    /**
     * kInline: the bytes. kHeap and kBorrowed: a pointer at kPointerAt and a
     * 64-bit size at kSizeAt.
     */
    char rest_[kInlineCapacity]{};
};

static_assert(sizeof(EloqStoreBytes) == 24);
}  // namespace eloqstore
