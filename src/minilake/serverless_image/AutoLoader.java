package io.minilake;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.spark.sql.AnalysisException;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan;
import org.apache.spark.sql.catalyst.plans.logical.UnresolvedDataSource;
import org.apache.spark.sql.catalyst.rules.Rule;
import org.apache.spark.sql.catalyst.util.CaseInsensitiveMap;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import scala.Option;
import scala.jdk.javaapi.CollectionConverters;
import scala.runtime.AbstractPartialFunction;

/**
 * Auto Loader: `spark.readStream.format("cloudFiles")`.
 *
 * <p>Spark's own file stream also reads each new file one time. This class finds the schema, keeps it
 * at the schema location, and gives the stream to Spark. It lists the folder to find new files. The
 * options for the notifications of a cloud have no effect, because the rows are the same.
 */
final class AutoLoader extends Rule<LogicalPlan> {
  private static final String PREFIX = "cloudfiles.";
  private static final Set<String> FORMATS =
      Set.of("avro", "binaryfile", "csv", "json", "orc", "parquet", "text", "xml");
  private static final Set<String> TEXT_FORMATS = Set.of("csv", "json", "xml");
  private static final Set<String> USED =
      Set.of(
          "format", "schemalocation", "schemahints", "schemaevolutionmode", "infercolumntypes", "partitioncolumns",
          "maxfilespertrigger", "maxbytespertrigger", "includeexistingfiles", "allowoverwrites", "cleansource",
          "validateoptions");
  /** How to find files in a cloud, and how fast. They change no rows. */
  private static final Set<String> IGNORED =
      Set.of(
          "backfillinterval", "clientid", "clientsecret", "connectionstring", "databricks.servicecredential",
          "fetchparallelism", "listonstart", "maxfileage", "pathrewrites", "projectid", "queuename", "queueurl", "region",
          "resourcegroup", "resourcetag", "rolearn", "roleexternalid", "rolesessionname", "stsendpoint", "subscription",
          "subscriptionid", "tenantid", "useincrementallisting", "usemanagedfileevents", "usenotifications",
          "usestrictglobber", "awsaccesskey", "awssecretkey", "client", "clientemail", "privatekey", "privatekeyid");

  private final SparkSession spark;

  AutoLoader(SparkSession spark) {
    this.spark = spark;
  }

  @Override
  public LogicalPlan apply(LogicalPlan plan) {
    return plan.resolveOperatorsUp(
        new AbstractPartialFunction<>() {
          @Override
          public boolean isDefinedAt(LogicalPlan node) {
            return node instanceof UnresolvedDataSource source && source.format().equalsIgnoreCase("cloudFiles");
          }

          @Override
          public LogicalPlan apply(LogicalPlan node) {
            return translate((UnresolvedDataSource) node);
          }
        });
  }

  private static IllegalArgumentException error(String message) {
    return new IllegalArgumentException("Auto Loader: " + message);
  }

  private LogicalPlan translate(UnresolvedDataSource source) {
    if (!source.isStreaming()) {
      throw error("cloudFiles is only for streams. Use spark.readStream.");
    }
    Map<String, String> cloud = new HashMap<>(); // without the prefix, in lower case
    Map<String, String> options = new HashMap<>();
    CollectionConverters.asJava(source.options().originalMap()).forEach((name, value) -> {
      String lower = name.toLowerCase(Locale.ROOT);
      if (lower.startsWith(PREFIX)) {
        cloud.put(lower.substring(PREFIX.length()), value);
      } else {
        options.put(name, value);
      }
    });
    checkOptions(cloud);

    List<String> paths = new ArrayList<>(CollectionConverters.asJava(source.paths()));
    options.keySet().removeIf(name -> {
      if (name.equalsIgnoreCase("path")) {
        paths.add(options.get(name));
        return true;
      }
      return false;
    });
    if (paths.isEmpty()) {
      throw error("load() needs a path.");
    }
    String format = cloud.get("format").toLowerCase(Locale.ROOT);
    if (!hasPartitions(paths, cloud.get("partitioncolumns"))) {
      // Auto Loader also reads the folders below the path. Spark does that only with this option.
      options.putIfAbsent("recursiveFileLookup", "true");
    }
    StructType schema =
        source.userSpecifiedSchema().isDefined()
            ? withHints(source.userSpecifiedSchema().get(), cloud.get("schemahints"))
            : findSchema(format, options, cloud, paths);
    addRescuedData(format, options);
    if (option(options, "rescuedDataColumn") != null && !Arrays.asList(schema.fieldNames()).contains(option(options, "rescuedDataColumn"))) {
      schema = schema.add(option(options, "rescuedDataColumn"), DataTypes.StringType);
    }

    if (cloud.containsKey("maxbytespertrigger") && !cloud.containsKey("maxfilespertrigger")) {
      options.put("maxBytesPerTrigger", cloud.get("maxbytespertrigger"));
    } else {
      options.put("maxFilesPerTrigger", cloud.getOrDefault("maxfilespertrigger", "1000"));
    }
    return new UnresolvedDataSource(
        format,
        Option.apply(schema),
        new CaseInsensitiveMap<>(immutable(options)),
        true,
        CollectionConverters.asScala(paths).toSeq());
  }

  private static scala.collection.immutable.Map<String, String> immutable(Map<String, String> map) {
    return scala.collection.immutable.Map$.MODULE$.from(CollectionConverters.asScala(map));
  }

  private static String option(Map<String, String> options, String name) {
    return options.entrySet().stream()
        .filter(option -> option.getKey().equalsIgnoreCase(name))
        .map(Map.Entry::getValue)
        .findFirst()
        .orElse(null);
  }

  private static void checkOptions(Map<String, String> cloud) {
    String format = cloud.get("format");
    if (format == null) {
      throw error("Set the option cloudFiles.format.");
    }
    if (!FORMATS.contains(format.toLowerCase(Locale.ROOT))) {
      throw error("The format '" + format + "' is not supported. Use one of " + FORMATS.stream().sorted().toList() + ".");
    }
    if (!"false".equalsIgnoreCase(cloud.get("validateoptions"))) {
      List<String> unknown =
          cloud.keySet().stream().filter(name -> !USED.contains(name) && !IGNORED.contains(name)).sorted().toList();
      if (!unknown.isEmpty()) {
        throw error("[CF_UNKNOWN_OPTION_KEYS_ERROR] Found unknown option keys: " + unknown + ".");
      }
    }
    refuse(cloud, "includeexistingfiles", "true", "cloudFiles.includeExistingFiles=false");
    refuse(cloud, "allowoverwrites", "false", "cloudFiles.allowOverwrites=true");
    refuse(cloud, "cleansource", "off", "cloudFiles.cleanSource");
    refuseRescue(cloud);
  }

  private static void refuse(Map<String, String> cloud, String name, String normal, String shown) {
    if (!cloud.getOrDefault(name, normal).equalsIgnoreCase(normal)) {
      throw error("MiniLake does not support " + shown + ".");
    }
  }

  private static void refuseRescue(Map<String, String> cloud) {
    String mode = cloud.getOrDefault("schemaevolutionmode", "none").toLowerCase(Locale.ROOT);
    if (!Set.of("none", "addnewcolumns", "failonnewcolumns").contains(mode)) {
      throw error("MiniLake does not support cloudFiles.schemaEvolutionMode=" + mode + ".");
    }
  }

  // The schema

  private StructType findSchema(
      String format, Map<String, String> options, Map<String, String> cloud, List<String> paths) {
    boolean isFixed = format.equals("text") || format.equals("binaryfile");
    String location = cloud.get("schemalocation");
    if (location == null && !isFixed) {
      throw error("Set the option cloudFiles.schemaLocation, or give a schema with .schema().");
    }
    Path file = location == null ? null : new Path(location, "_schemas/0");
    StructType known = file == null ? null : readSchema(file);
    StructType found = infer(format, options, cloud, paths);
    if (found == null || found.isEmpty()) {
      if (known == null) {
        throw error(
            "[CF_EMPTY_DIR_FOR_SCHEMA_INFERENCE] Cannot infer the schema, because there are no files with data in "
                + paths + ". Add a file, or give a schema with .schema().");
      }
      found = known;
    }
    StructType result = known == null ? found : known;
    List<String> added = new ArrayList<>();
    for (StructField field : found.fields()) {
      if (Arrays.stream(result.fieldNames()).noneMatch(field.name()::equalsIgnoreCase)) {
        result = result.add(field);
        added.add(field.name());
      }
    }
    String mode = cloud.getOrDefault("schemaevolutionmode", "addNewColumns").toLowerCase(Locale.ROOT);
    if (known != null && !added.isEmpty()) {
      if (mode.equals("none")) {
        result = known;
      } else {
        if (mode.equals("addnewcolumns")) {
          writeSchema(file, result);
        }
        // As on Databricks: the stream stops, and the next run has the new columns.
        throw error(
            "[UNKNOWN_FIELD_EXCEPTION.NEW_FIELDS_IN_FILE] Encountered unknown fields during parsing: " + added
                + ", which can be fixed by an automatic retry: " + mode.equals("addnewcolumns"));
      }
    } else if (known == null && file != null) {
      writeSchema(file, result);
    }
    if (!isFixed && option(options, "rescuedDataColumn") == null) {
      options.put("rescuedDataColumn", "_rescued_data");
    }
    return withHints(result, cloud.get("schemahints"));
  }

  /** The schema of the files that are there now, or null if there are none. */
  private StructType infer(String format, Map<String, String> options, Map<String, String> cloud, List<String> paths) {
    boolean keepTypes = !TEXT_FORMATS.contains(format) || "true".equalsIgnoreCase(cloud.get("infercolumntypes"));
    Map<String, String> reader = new HashMap<>(options);
    if (!keepTypes) {
      // Text in CSV. JSON and XML find the structure, which becomes text below.
      reader.put("inferSchema", "false");
    } else if (format.equals("csv")) {
      reader.put("inferSchema", "true");
    }
    StructType schema;
    try {
      Dataset<Row> files = spark.read().format(format).options(reader).load(paths.toArray(new String[0]));
      schema = files.schema();
    } catch (Exception e) {
      if (e instanceof AnalysisException error
          && List.of("UNABLE_TO_INFER_SCHEMA", "PATH_NOT_FOUND").contains(String.valueOf(error.getCondition()))) {
        return null;
      }
      throw MiniLakeCatalog.<RuntimeException>unchecked(e);
    }
    StructType result = new StructType();
    for (StructField field : schema.fields()) {
      if (!field.name().equals("_corrupt_record")) {
        result = result.add(field.name(), keepTypes ? field.dataType() : DataTypes.StringType, true, field.metadata());
      }
    }
    return result;
  }

  private static StructType withHints(StructType schema, String hints) {
    if (hints == null || hints.isBlank()) {
      return schema;
    }
    StructType wanted = StructType.fromDDL(hints);
    StructType result = new StructType();
    for (StructField field : schema.fields()) {
      StructField hint =
          Arrays.stream(wanted.fields()).filter(h -> h.name().equalsIgnoreCase(field.name())).findFirst().orElse(field);
      result = result.add(field.name(), hint.dataType(), true, field.metadata());
    }
    for (StructField hint : wanted.fields()) {
      if (Arrays.stream(schema.fieldNames()).noneMatch(hint.name()::equalsIgnoreCase)) {
        result = result.add(hint);
      }
    }
    return result;
  }

  /**
   * Spark puts a record that does not fit the schema into one column. Databricks puts only the
   * values that do not fit there, so the text is longer here.
   */
  private static void addRescuedData(String format, Map<String, String> options) {
    String column = option(options, "rescuedDataColumn");
    if (column != null && TEXT_FORMATS.contains(format)) {
      options.put("columnNameOfCorruptRecord", column);
    }
  }

  // Files

  private FileSystem fileSystem(Path path) throws IOException {
    return path.getFileSystem(spark.sparkContext().hadoopConfiguration());
  }

  private StructType readSchema(Path file) {
    try {
      FileSystem files = fileSystem(file);
      if (!files.exists(file)) {
        return null;
      }
      try (FSDataInputStream stream = files.open(file)) {
        return (StructType) DataType.fromJson(new String(stream.readAllBytes(), StandardCharsets.UTF_8));
      }
    } catch (IOException e) {
      throw error("Cannot read the schema location: " + e);
    }
  }

  private void writeSchema(Path file, StructType schema) {
    try (FSDataOutputStream stream = fileSystem(file).create(file, true)) {
      stream.write(schema.json().getBytes(StandardCharsets.UTF_8));
    } catch (IOException e) {
      throw error("Cannot write to the schema location: " + e);
    }
  }

  /** True if there is a folder such as `day=1`. Then the names of the folders become columns. */
  private boolean hasPartitions(List<String> paths, String wanted) {
    if (wanted != null && wanted.isBlank()) {
      return false;
    }
    try {
      for (String name : paths) {
        Path path = new Path(name);
        FileStatus[] found = fileSystem(path).globStatus(path);
        for (FileStatus status : found == null ? new FileStatus[0] : found) {
          if (status.isDirectory() && Arrays.stream(fileSystem(path).listStatus(status.getPath()))
              .anyMatch(child -> child.isDirectory() && child.getPath().getName().contains("="))) {
            return true;
          }
        }
      }
      return false;
    } catch (IOException e) {
      throw error("Cannot list the files: " + e);
    }
  }
}
