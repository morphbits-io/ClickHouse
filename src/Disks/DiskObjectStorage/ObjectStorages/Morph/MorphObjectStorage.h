#pragma once

#include <Common/Logger.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <IO/HTTPHeaderEntries.h>
#include <Interpreters/Context_fwd.h>

namespace DB
{

/// Reads the Parquet files of a Morph bucket.
///
/// Morph stores an uploaded Parquet file as one object per row group, but serves it by its
/// name as the file that was uploaded: a byte range of it is read from the objects that hold
/// it. So here an object is a whole Parquet file, the Parquet reader chooses the row groups
/// and the columns by the footer of the file, and requests only their byte ranges.
class MorphObjectStorage : public IObjectStorage
{
public:
    MorphObjectStorage(String endpoint_, String bucket_, String token_, ContextPtr context_);

    std::string getName() const override { return "Morph"; }
    ObjectStorageType getType() const override { return ObjectStorageType::Morph; }
    std::string getCommonKeyPrefix() const override { return {}; }
    std::string getDescription() const override;

    bool exists(const StoredObject & object) const override;

    std::unique_ptr<ReadBufferFromFileBase> readObject(
        const StoredObject & object,
        const ReadSettings & read_settings,
        std::optional<size_t> read_hint = {},
        bool use_external_buffer = false,
        bool restrict_seek = false) const override;

    std::unique_ptr<WriteBufferFromFileBase> writeObject(
        const StoredObject & object,
        WriteMode mode,
        std::optional<ObjectAttributes> attributes = {},
        size_t buf_size = DBMS_DEFAULT_BUFFER_SIZE,
        const WriteSettings & write_settings = {}) override;

    /// Lists the uploaded files whose names start with `path`. The row-group objects that the
    /// files are stored as are not listed.
    void listObjects(const std::string & path, RelativePathsWithMetadata & children, size_t max_keys) const override;

    ObjectMetadata getObjectMetadata(const std::string & path, bool with_tags) const override;
    std::optional<ObjectMetadata> tryGetObjectMetadata(const std::string & path, bool with_tags) const override;

    void removeObjectIfExists(const StoredObject & object) override;
    void removeObjectsIfExist(const StoredObjects & objects, StoredObjects * successful_objects = nullptr) override;

    void copyObject(
        const StoredObject & object_from,
        const StoredObject & object_to,
        const ReadSettings & read_settings,
        const WriteSettings & write_settings,
        std::optional<ObjectAttributes> object_to_attributes = {}) override;

    void shutdown() override {}
    void startup() override {}

    String getObjectsNamespace() const override { return bucket; }
    ObjectStorageKeyGeneratorPtr createKeyGenerator() const override;

    bool isRemote() const override { return true; }
    bool isReadOnly() const override { return true; }

private:
    [[noreturn]] static void throwReadOnly();

    /// The headers of a request. Throws if `http_forbid_headers` forbids to send the token.
    HTTPHeaderEntries makeAuthHeaders() const;
    /// Throws if there is no endpoint to send requests to.
    void checkEndpoint() const;
    /// URL of the listing of the uploaded files.
    String makeListURL() const;
    /// URL an uploaded file is read by.
    String makeFileURL(const String & file_name) const;
    /// One listing: the files whose names start with `prefix`, at most `max_keys` of them if it
    /// is not zero.
    RelativePathsWithMetadata fetchFiles(const std::string & prefix, size_t max_keys) const;

    const String endpoint;
    const String bucket;
    const String token;
    const ContextPtr context;
    const LoggerPtr log;
};

}
