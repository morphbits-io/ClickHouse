#pragma once

#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Parsers/IAST_fwd.h>
#include <Storages/ObjectStorage/Common.h>
#include <Storages/ObjectStorage/StorageObjectStorage.h>

namespace DB
{

struct MorphStorageParsedArguments : private StorageParsedArguments
{
    friend class StorageMorphConfiguration;

    static constexpr auto max_number_of_arguments_with_structure = 6;
    static constexpr auto signatures_with_structure
        = " - bucket, token\n"
          " - bucket, token, path\n"
          " - bucket, token, path, format\n"
          " - bucket, token, path, format, structure\n"
          " - bucket, token, path, format, structure, compression_method\n";

    static constexpr auto max_number_of_arguments_without_structure = 5;
    static constexpr auto signatures_without_structure
        = " - bucket, token\n"
          " - bucket, token, path\n"
          " - bucket, token, path, format\n"
          " - bucket, token, path, format, compression_method\n";

    static constexpr const char * getSignatures(bool with_structure = true)
    {
        return with_structure ? signatures_with_structure : signatures_without_structure;
    }

    static constexpr size_t getMaxNumberOfArguments(bool with_structure = true)
    {
        return with_structure ? max_number_of_arguments_with_structure : max_number_of_arguments_without_structure;
    }

    String bucket;
    String token;
    String endpoint;
    String path;

    void fromNamedCollection(const NamedCollection & collection, ContextPtr context);
    void fromAST(ASTs & args, ContextPtr context, bool with_structure);
};

class StorageMorphConfiguration : public StorageObjectStorageConfiguration
{
public:
    static constexpr auto type = ObjectStorageType::Morph;
    static constexpr auto type_name = "morph";
    static constexpr auto engine_name = "Morph";

    StorageMorphConfiguration() = default;

    ObjectStorageType getType() const override { return type; }
    std::string getTypeName() const override { return type_name; }
    std::string getEngineName() const override { return engine_name; }
    SecretArgumentsSpec getSecretArgumentsSpec() const override;
    std::string getNamespaceType() const override { return "bucket"; }

    Path getRawPath() const override { return path; }
    void setRawPath(const Path & path_) override { path = path_; }
    String getRawURI() const override { return raw_uri; }

    String getNamespace() const override { return bucket; }
    String getDataSourceDescription() const override;
    StorageObjectStorageQuerySettings getQuerySettings(const ContextPtr & context) const override;

    void check(ContextPtr context) override;
    void validateNamespace(const String & name) const override;
    bool supportsWrites() const override { return false; }

    ObjectStoragePtr createObjectStorage(ContextPtr context, bool is_readonly, CredentialsConfigurationCallback refresh_credentials_callback) override;

    void addStructureAndFormatToArgsIfNeeded(
        ASTs & args, const String & structure_, const String & format_, ContextPtr context, bool with_structure) override;

protected:
    const Paths & getPathsImpl() const override TSA_REQUIRES_SHARED(paths_mutex) { return paths; }
    void setPathsImpl(const Paths & paths_) override TSA_REQUIRES(paths_mutex) { paths = paths_; }

private:
    void initializeFromParsedArguments(const MorphStorageParsedArguments & parsed_arguments);
    void fromNamedCollection(const NamedCollection & collection, ContextPtr context) override;
    void fromAST(ASTs & args, ContextPtr context, bool with_structure) override;

    String bucket;
    String token;
    String endpoint;
    String raw_uri;
    Path path;
    Paths paths TSA_GUARDED_BY(paths_mutex);
};

/// The `SecretArgumentsSpec` of the `Morph` table engine and the `morph` table function.
SecretArgumentsSpec morphSecretArguments();

}
