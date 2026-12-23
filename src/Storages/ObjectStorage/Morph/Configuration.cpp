#include <Storages/ObjectStorage/Morph/Configuration.h>

#include <Common/RemoteHostFilter.h>
#include <Core/Settings.h>
#include <Disks/DiskObjectStorage/ObjectStorages/Morph/MorphObjectStorage.h>
#include <Interpreters/Context.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/IAST.h>
#include <Storages/NamedCollectionsHelpers.h>
#include <Storages/ObjectStorage/Utils.h>
#include <Storages/checkAndGetLiteralArgument.h>

#include <Poco/URI.h>
#include <fmt/format.h>

#include <array>
#include <string_view>

namespace DB
{
namespace Setting
{
    extern const SettingsBool morph_ignore_file_doesnt_exist;
    extern const SettingsBool morph_skip_empty_files;
    extern const SettingsBool morph_throw_on_zero_files_match;
    extern const SettingsSchemaInferenceMode schema_inference_mode;
    extern const SettingsBool schema_inference_use_cache_for_morph;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int LOGICAL_ERROR;
}

namespace
{

constexpr std::array<std::string_view, 7> named_collection_keys
    = {"bucket", "token", "endpoint", "path", "format", "compression_method", "structure"};

/// Without a path, all the files of the bucket are read: `**` matches every name,
/// whatever "directories" it has.
constexpr auto DEFAULT_PATH = "**";

String trimTrailingSlash(String value)
{
    while (!value.empty() && value.back() == '/')
        value.pop_back();
    return value;
}

/// The endpoint of the server configuration, used when a named collection does not have one:
///   <clickhouse><morph_object_storage><endpoint>http://host:port</endpoint></morph_object_storage></clickhouse>
/// Empty if it is not set. There is no built-in endpoint: the token must not be sent to a host
/// that neither the administrator nor the user has named.
String getConfiguredEndpoint(const ContextPtr & context)
{
    return trimTrailingSlash(context->getConfigRefSlow().getString("morph_object_storage.endpoint", ""));
}

constexpr auto ENDPOINT_IS_NOT_SET
    = "The endpoint of Morph is not set: set `morph_object_storage.endpoint` in the server configuration "
      "or the `endpoint` key of a named collection";

}

SecretArgumentsSpec morphSecretArguments()
{
    /// morph('bucket', 'token', ...)
    return {.positional_secret_slots = {1}, .secret_keys = {"token"}, .destination_keys = {"endpoint"}};
}

SecretArgumentsSpec StorageMorphConfiguration::getSecretArgumentsSpec() const
{
    return morphSecretArguments();
}

void MorphStorageParsedArguments::fromNamedCollection(const NamedCollection & collection, ContextPtr context)
{
    bucket = collection.get<String>("bucket");
    token = collection.get<String>("token");
    endpoint = trimTrailingSlash(collection.getOrDefault<String>("endpoint", getConfiguredEndpoint(context)));
    path = collection.getOrDefault<String>("path", DEFAULT_PATH);

    format = collection.getOrDefault<String>("format", "auto");
    compression_method = collection.getOrDefault<String>("compression_method", "auto");
    structure = collection.getOrDefault<String>("structure", "auto");
}

void MorphStorageParsedArguments::fromAST(ASTs & args, ContextPtr context, bool with_structure)
{
    if (args.size() < 2 || args.size() > getMaxNumberOfArguments(with_structure))
        throw Exception(
            ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
            "Storage Morph requires 2 to {} arguments. All supported signatures:\n{}",
            getMaxNumberOfArguments(with_structure),
            getSignatures(with_structure));

    for (auto & arg : args)
        arg = evaluateConstantExpressionOrIdentifierAsLiteral(arg, context);

    bucket = checkAndGetLiteralArgument<String>(args[0], "bucket");
    token = checkAndGetLiteralArgument<String>(args[1], "token");

    path = args.size() > 2 ? checkAndGetLiteralArgument<String>(args[2], "path") : DEFAULT_PATH;

    if (args.size() > 3)
        format = checkAndGetLiteralArgument<String>(args[3], "format");

    if (with_structure)
    {
        if (args.size() > 4)
            structure = checkAndGetLiteralArgument<String>(args[4], "structure");
        if (args.size() > 5)
            compression_method = checkAndGetLiteralArgument<String>(args[5], "compression_method");
    }
    else if (args.size() > 4)
    {
        compression_method = checkAndGetLiteralArgument<String>(args[4], "compression_method");
    }

    endpoint = getConfiguredEndpoint(context);
}

String StorageMorphConfiguration::getDataSourceDescription() const
{
    return fmt::format("{}/{}", endpoint, bucket);
}

StorageObjectStorageQuerySettings StorageMorphConfiguration::getQuerySettings(const ContextPtr & context) const
{
    const auto & settings = context->getSettingsRef();
    return StorageObjectStorageQuerySettings{
        .truncate_on_insert = false,
        .create_new_file_on_insert = false,
        .schema_inference_use_cache = settings[Setting::schema_inference_use_cache_for_morph],
        .schema_inference_mode = settings[Setting::schema_inference_mode],
        .skip_empty_files = settings[Setting::morph_skip_empty_files],
        /// `MorphObjectStorage` pages the listing itself, and the default `IObjectStorage::iterate`
        /// takes this value as a limit on the whole listing, so it must not be limited here.
        .list_object_keys_size = 0,
        .throw_on_zero_files_match = settings[Setting::morph_throw_on_zero_files_match],
        .ignore_non_existent_file = settings[Setting::morph_ignore_file_doesnt_exist],
    };
}

void StorageMorphConfiguration::check(ContextPtr context)
{
    validateNamespace(bucket);
    /// A table created before keeps loading when the endpoint is removed from the server
    /// configuration; reading from it throws then, see `MorphObjectStorage`.
    if (endpoint.empty() && !is_replayed_definition && !arguments_from_stored_definition)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, ENDPOINT_IS_NOT_SET);
    if (!endpoint.empty())
        context->getRemoteHostFilter().checkURL(Poco::URI(endpoint));
    StorageObjectStorageConfiguration::check(context);
}

void StorageMorphConfiguration::validateNamespace(const String & name) const
{
    if (name.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Morph bucket cannot be empty");
}

ObjectStoragePtr StorageMorphConfiguration::createObjectStorage(ContextPtr context, bool, CredentialsConfigurationCallback)
{
    assertInitialized();
    return std::make_shared<MorphObjectStorage>(endpoint, bucket, token, context);
}

void StorageMorphConfiguration::addStructureAndFormatToArgsIfNeeded(
    ASTs & args,
    const String & structure_,
    const String & format_,
    ContextPtr context,
    bool with_structure)
{
    if (auto collection = tryGetNamedCollectionWithOverrides(
            args, context, morphSecretArguments(), true, nullptr, nullptr, nullptr, is_replayed_definition))
    {
        if (collection->getOrDefault<String>("format", "auto") == "auto")
        {
            ASTs format_equal_func_args = {make_intrusive<ASTIdentifier>("format"), make_intrusive<ASTLiteral>(format_)};
            auto format_equal_func = makeASTOperator("equals", std::move(format_equal_func_args));
            args.push_back(format_equal_func);
        }

        if (with_structure && collection->getOrDefault<String>("structure", "auto") == "auto")
        {
            ASTs structure_equal_func_args = {make_intrusive<ASTIdentifier>("structure"), make_intrusive<ASTLiteral>(structure_)};
            auto structure_equal_func = makeASTOperator("equals", std::move(structure_equal_func_args));
            args.push_back(structure_equal_func);
        }

        return;
    }

    if (args.size() < 2 || args.size() > MorphStorageParsedArguments::getMaxNumberOfArguments(with_structure))
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Expected 2 to {} arguments in table function morph, got {}",
            MorphStorageParsedArguments::getMaxNumberOfArguments(with_structure),
            args.size());

    auto format_literal = make_intrusive<ASTLiteral>(format_);
    auto structure_literal = make_intrusive<ASTLiteral>(structure_);

    for (auto & arg : args)
        arg = evaluateConstantExpressionOrIdentifierAsLiteral(arg, context);

    /// The format goes after the path, so the path must be there.
    if (args.size() == 2)
        args.push_back(make_intrusive<ASTLiteral>(DEFAULT_PATH));

    /// morph(bucket, token, path)
    /// morph(bucket, token, path, format)
    /// morph(bucket, token, path, format, structure)
    /// morph(bucket, token, path, format, structure, compression_method)
    /// Morph(bucket, token, path, format, compression_method)
    if (args.size() == 3)
        args.push_back(format_literal);
    else if (checkAndGetLiteralArgument<String>(args[3], "format") == "auto")
        args[3] = format_literal;

    if (with_structure)
    {
        if (args.size() == 4)
            args.push_back(structure_literal);
        else if (checkAndGetLiteralArgument<String>(args[4], "structure") == "auto")
            args[4] = structure_literal;
    }
}

void StorageMorphConfiguration::initializeFromParsedArguments(const MorphStorageParsedArguments & parsed_arguments)
{
    /// Validate upfront so empty-bucket errors surface before schema inference
    /// triggers any HTTP I/O against the Morph endpoint.
    validateNamespace(parsed_arguments.bucket);
    /// A table created before keeps loading when the endpoint is removed from the server configuration.
    if (parsed_arguments.endpoint.empty() && !is_replayed_definition && !arguments_from_stored_definition)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, ENDPOINT_IS_NOT_SET);

    StorageObjectStorageConfiguration::initializeFromParsedArguments(parsed_arguments);
    bucket = parsed_arguments.bucket;
    token = parsed_arguments.token;
    endpoint = trimTrailingSlash(parsed_arguments.endpoint);
    raw_uri = fmt::format("{}/v1/buckets/{}", endpoint, bucket);
    path = parsed_arguments.path.empty() ? DEFAULT_PATH : parsed_arguments.path;
}

void StorageMorphConfiguration::fromNamedCollection(const NamedCollection & collection, ContextPtr context)
{
    /// An unknown key must not be ignored: with a misspelled `endpoint`, the token is sent
    /// to the endpoint of the server configuration.
    /// A stored definition keeps loading with the keys it was created with.
    if (!is_replayed_definition && !arguments_from_stored_definition)
        validateNamedCollectionOverrides(collection, named_collection_keys, context);

    MorphStorageParsedArguments parsed_arguments;
    parsed_arguments.fromNamedCollection(collection, context);
    initializeFromParsedArguments(parsed_arguments);
    setPaths({path});
}

void StorageMorphConfiguration::fromAST(ASTs & args, ContextPtr context, bool with_structure)
{
    MorphStorageParsedArguments parsed_arguments;
    parsed_arguments.fromAST(args, context, with_structure);
    initializeFromParsedArguments(parsed_arguments);
    setPaths({path});
}

}
