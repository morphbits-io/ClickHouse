#include <Disks/DiskObjectStorage/ObjectStorages/Morph/MorphObjectStorage.h>

#include <Common/HTTPHeaderFilter.h>
#include <Common/logger_useful.h>
#include <Disks/DiskObjectStorage/ObjectStorages/Morph/ReadBufferFromMorphServer.h>
#include <IO/ConnectionTimeouts.h>
#include <IO/ReadHelpers.h>
#include <IO/ReadWriteBufferFromHTTP.h>
#include <Interpreters/Context.h>

#include <Poco/JSON/Array.h>
#include <Poco/JSON/Object.h>
#include <Poco/JSON/Parser.h>
#include <Poco/URI.h>
#include <fmt/format.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int FILE_DOESNT_EXIST;
    extern const int NOT_IMPLEMENTED;
    extern const int RECEIVED_ERROR_FROM_REMOTE_IO_SERVER;
}

namespace
{

/// Morph allows at most 1000 objects per list response.
constexpr size_t MORPH_LIST_MAX_ITEMS = 1000;

/// The attributes of a file in the listing: its name and the size of the uploaded file.
constexpr auto ATTRIBUTE_FILE_PATH = "FilePath";
constexpr auto ATTRIBUTE_FILE_SIZE = "ParquetFileSize";

/// Encode a bucket or object name for the path of a URL, keeping '/' as a path
/// separator (Morph object names are file-like and may contain slashes). `?` and
/// `#` are encoded: otherwise they start the query or the fragment of the URL.
String encodePathSegment(const String & value)
{
    String encoded;
    Poco::URI::encode(value, "?#", encoded);
    return encoded;
}

/// Translate one entry of the `objects` array of a listing into a `RelativePathWithMetadata`.
RelativePathWithMetadataPtr parseFileEntry(const Poco::Dynamic::Var & entry_value, const String & bucket)
{
    if (entry_value.type() != typeid(Poco::JSON::Object::Ptr))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "An entry of the Morph listing of bucket {} is not an object", bucket);
    const auto entry = entry_value.extract<Poco::JSON::Object::Ptr>();

    const auto attributes_value = entry->get("attributes");
    if (attributes_value.type() != typeid(Poco::JSON::Object::Ptr))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "An entry of the Morph listing of bucket {} has no attributes", bucket);
    const auto attributes = attributes_value.extract<Poco::JSON::Object::Ptr>();

    const auto path_value = attributes->get(ATTRIBUTE_FILE_PATH);
    if (!path_value.isString() || path_value.convert<String>().empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "An entry of the Morph listing of bucket {} has no name", bucket);
    const auto path = path_value.convert<String>();

    const auto size_value = attributes->get(ATTRIBUTE_FILE_SIZE);
    if (size_value.isEmpty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The file {} in the Morph listing of bucket {} has no size", path, bucket);

    ObjectMetadata metadata;
    metadata.size_bytes = parse<UInt64>(size_value.convert<String>());
    /// The time of the upload is not in the listing.
    metadata.is_last_modified_known = false;

    /// A file is uploaded as a whole, and another upload under the same name gets another id.
    /// So the id identifies the content of the file, for the caches keyed by the content
    /// (such as the Parquet metadata cache).
    const auto id_value = entry->get("objectId");
    if (id_value.isString())
        metadata.immutable_content_id = id_value.convert<String>();

    return std::make_shared<RelativePathWithMetadata>(path, std::move(metadata));
}

}

MorphObjectStorage::MorphObjectStorage(String endpoint_, String bucket_, String token_, ContextPtr context_)
    : endpoint(std::move(endpoint_))
    , bucket(std::move(bucket_))
    , token(std::move(token_))
    , context(std::move(context_))
    , log(getLogger("MorphObjectStorage"))
{
}

std::string MorphObjectStorage::getDescription() const
{
    return fmt::format("{}/{}", endpoint, bucket);
}

bool MorphObjectStorage::exists(const StoredObject & object) const
{
    return tryGetObjectMetadata(object.remote_path, /* with_tags */ false).has_value();
}

std::unique_ptr<ReadBufferFromFileBase> MorphObjectStorage::readObject(
    const StoredObject & object,
    const ReadSettings & read_settings,
    std::optional<size_t> /* read_hint */,
    bool use_external_buffer,
    bool /* restrict_seek */) const
{
    /// With the size from the listing, `ReadBufferFromMorphServer::tryGetFileSize` does not send
    /// a HEAD for each read. `0` means that the size is unknown.
    const size_t file_size = object.bytes_size != StoredObject::UnknownSize ? object.bytes_size : 0;

    return std::make_unique<ReadBufferFromMorphServer>(
        makeFileURL(object.remote_path),
        context,
        file_size,
        patchSettings(read_settings),
        use_external_buffer,
        makeAuthHeaders());
}

std::unique_ptr<WriteBufferFromFileBase> MorphObjectStorage::writeObject(
    const StoredObject &,
    WriteMode,
    std::optional<ObjectAttributes>,
    size_t,
    const WriteSettings &)
{
    throwReadOnly();
}

void MorphObjectStorage::listObjects(const std::string & path, RelativePathsWithMetadata & children, size_t max_keys) const
{
    if (max_keys > 0 && children.size() >= max_keys)
        return;

    const size_t remaining = max_keys > 0 ? max_keys - children.size() : 0;
    auto files = fetchFiles(path, remaining);
    children.insert(children.end(), std::make_move_iterator(files.begin()), std::make_move_iterator(files.end()));
}

ObjectMetadata MorphObjectStorage::getObjectMetadata(const std::string & path, bool with_tags) const
{
    auto metadata = tryGetObjectMetadata(path, with_tags);
    if (!metadata)
        throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "No such file in Morph bucket {}: {}", bucket, path);
    return *metadata;
}

std::optional<ObjectMetadata> MorphObjectStorage::tryGetObjectMetadata(const std::string & path, bool) const
{
    /// The listing is asked, not a `HEAD` of the file: only it has the id of the content of the
    /// file. The names that start with `path` are few, usually the file itself.
    for (const auto & file : fetchFiles(path, /* max_keys */ 0))
    {
        if (file->relative_path == path)
            return file->metadata;
    }
    return std::nullopt;
}

void MorphObjectStorage::removeObjectIfExists(const StoredObject &)
{
    throwReadOnly();
}

void MorphObjectStorage::removeObjectsIfExist(const StoredObjects &, StoredObjects *)
{
    throwReadOnly();
}

void MorphObjectStorage::copyObject(const StoredObject &, const StoredObject &, const ReadSettings &, const WriteSettings &, std::optional<ObjectAttributes>)
{
    throwReadOnly();
}

ObjectStorageKeyGeneratorPtr MorphObjectStorage::createKeyGenerator() const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "createKeyGenerator is not supported for {}", getName());
}

void MorphObjectStorage::throwReadOnly()
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Only read-only operations are supported in MorphObjectStorage");
}

HTTPHeaderEntries MorphObjectStorage::makeAuthHeaders() const
{
    HTTPHeaderEntries headers;
    if (!token.empty())
        headers.emplace_back("Authorization", fmt::format("Bearer {}", token));
    /// Every request takes its headers from here, so this enforces `http_forbid_headers`
    /// before any network access: the token is a value of the user, sent in a header.
    context->getHTTPHeaderFilter().checkHeaders(headers);
    return headers;
}

void MorphObjectStorage::checkEndpoint() const
{
    /// Only a table created before the endpoint was removed from the server configuration gets here.
    if (endpoint.empty())
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "The endpoint of Morph is not set: set `morph_object_storage.endpoint` in the server configuration");
}

String MorphObjectStorage::makeListURL() const
{
    checkEndpoint();
    return fmt::format("{}/v1/buckets/{}/parquets", endpoint, encodePathSegment(bucket));
}

String MorphObjectStorage::makeFileURL(const String & file_name) const
{
    checkEndpoint();
    return fmt::format("{}/v1/buckets/{}/parquets/{}", endpoint, encodePathSegment(bucket), encodePathSegment(file_name));
}

RelativePathsWithMetadata MorphObjectStorage::fetchFiles(const std::string & prefix, size_t max_keys) const
{
    RelativePathsWithMetadata files;

    const auto headers = makeAuthHeaders();
    const auto timeouts = ConnectionTimeouts::getHTTPTimeouts(context->getSettingsRef(), context->getServerSettings());

    String cursor;
    while (true)
    {
        size_t page_limit = MORPH_LIST_MAX_ITEMS;
        if (max_keys > 0)
            page_limit = std::min(page_limit, max_keys - files.size());

        Poco::URI uri(makeListURL());
        Poco::URI::QueryParameters query_parameters;
        if (!prefix.empty())
            query_parameters.emplace_back("prefix", prefix);
        query_parameters.emplace_back("maxItems", std::to_string(page_limit));
        if (!cursor.empty())
            query_parameters.emplace_back("cursor", cursor);
        uri.setQueryParameters(query_parameters);

        LOG_DEBUG(log, "Listing Morph files: {}", uri.toString());

        auto buffer = BuilderRWBufferFromHTTP(uri)
            .withConnectionGroup(HTTPConnectionGroupType::DISK)
            .withSettings(context->getReadSettings())
            .withTimeouts(timeouts)
            .withHostFilter(&context->getRemoteHostFilter())
            .withHeaders(headers)
            .withDelayInit(false)
            .withSkipNotFound(false)
            .create(Poco::Net::HTTPBasicCredentials{});

        String response;
        readStringUntilEOF(response, *buffer);

        Poco::JSON::Parser parser;
        const auto parsed = parser.parse(response);
        if (parsed.type() != typeid(Poco::JSON::Object::Ptr))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unexpected response of Morph to the listing of bucket {}", bucket);

        const auto root = parsed.extract<Poco::JSON::Object::Ptr>();

        /// Some storage nodes did not answer, so files may be missing. Reading only the listed ones
        /// would silently give a wrong result.
        if (root->optValue<bool>("incomplete", false))
            throw Exception(
                ErrorCodes::RECEIVED_ERROR_FROM_REMOTE_IO_SERVER,
                "The Morph listing of bucket {} is incomplete: some storage nodes did not answer, try again later",
                bucket);

        const auto array_value = root->get("objects");
        if (array_value.type() != typeid(Poco::JSON::Array::Ptr))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The response of Morph to the listing of bucket {} has no `objects` array", bucket);

        const auto array = array_value.extract<Poco::JSON::Array::Ptr>();
        /// `Poco::JSON::Array::get` takes `unsigned int`; pages are capped at 1000 items.
        const auto array_size = static_cast<unsigned int>(array->size());
        for (unsigned int i = 0; i < array_size; ++i)
        {
            if (max_keys > 0 && files.size() >= max_keys)
                break;
            files.emplace_back(parseFileEntry(array->get(i), bucket));
        }

        cursor.clear();
        if (root->has("cursor"))
        {
            const auto cursor_value = root->get("cursor");
            if (cursor_value.isString())
                cursor = cursor_value.convert<String>();
        }

        if (cursor.empty() || (max_keys > 0 && files.size() >= max_keys))
            break;
    }

    return files;
}

}
