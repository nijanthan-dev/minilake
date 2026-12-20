package io.minilake;

import io.unitycatalog.spark.UCSingleCatalog;
import java.lang.reflect.Field;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import org.apache.hadoop.fs.Path;
import org.apache.spark.sql.catalyst.analysis.NoSuchNamespaceException;
import org.apache.spark.sql.catalyst.analysis.NoSuchTableException;
import org.apache.spark.sql.connector.catalog.Column;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.StagedTable;
import org.apache.spark.sql.connector.catalog.StagingTableCatalog;
import org.apache.spark.sql.connector.catalog.Table;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.apache.spark.sql.connector.catalog.View;
import org.apache.spark.sql.connector.expressions.Transform;
import org.apache.spark.sql.internal.SQLConf;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;

/**
 * The Unity Catalog connector, with managed tables that other programs can read.
 *
 * <p>The connector makes each managed table a "catalog-managed" Delta table: the catalog server
 * keeps a part of the Delta log. DuckDB, which runs MiniLake's SQL, cannot read such a table. This
 * class gives a table without a LOCATION a folder below `managedRoot` instead, and creates a normal
 * Delta table there. MiniLake shows the tables below that folder as MANAGED, and deletes their
 * files when the table is dropped.
 */
public class MiniLakeCatalog extends UCSingleCatalog {
  private static final String HIDDEN = "minilake.hiddenTables";
  private String managedRoot;
  private StagingTableCatalog delta;

  @Override
  public void initialize(String name, CaseInsensitiveStringMap options) {
    super.initialize(name, options);
    managedRoot = options.get("managedRoot");
    try {
      Field delegate = UCSingleCatalog.class.getDeclaredField("delegate");
      delegate.setAccessible(true);
      delta = (StagingTableCatalog) delegate.get(this);
    } catch (ReflectiveOperationException e) {
      throw new IllegalStateException("This version of the Unity Catalog connector is not supported", e);
    }
  }

  /**
   * While a pipeline defines its datasets, the tables of its last update are hidden. Spark looks at some
   * queries at once, for example those with withColumn. If it finds a table, the query does not wait for the
   * dataset of the update, and reads the old rows. If it finds nothing, the query waits.
   */
  @Override
  public Table loadTable(Identifier table) {
    String hidden = SQLConf.get().getConfString(HIDDEN, "");
    if (!hidden.isEmpty() && table.namespace().length == 1) {
      String name = String.join(".", name(), table.namespace()[0], table.name()).toLowerCase(Locale.ROOT);
      if (Arrays.asList(hidden.split(",")).contains(name)) {
        throw MiniLakeCatalog.<RuntimeException>unchecked(new NoSuchTableException(table));
      }
    }
    return super.loadTable(table);
  }

  private boolean isManaged(Identifier table, Map<String, String> properties) {
    boolean managed =
        table.namespace().length == 1
            && !table.name().startsWith("/")
            && !properties.containsKey(TableCatalog.PROP_LOCATION)
            && !properties.containsKey(TableCatalog.PROP_EXTERNAL);
    String format = properties.getOrDefault(TableCatalog.PROP_PROVIDER, "delta");
    if (managed && !format.equalsIgnoreCase("delta")) {
      throw new UnsupportedOperationException(
          "A managed table must be a Delta table, not " + format + ". Add a LOCATION, or remove the format.");
    }
    return managed;
  }

  private Map<String, String> at(String location, Map<String, String> properties) {
    Map<String, String> result = new HashMap<>(properties);
    result.put(TableCatalog.PROP_LOCATION, location);
    result.putIfAbsent(TableCatalog.PROP_PROVIDER, "delta");
    return result;
  }

  /** A new folder each time, because the files of a dropped table can still be in use. */
  private String newLocation(Identifier table) {
    return String.join("/", managedRoot, name(), table.namespace()[0], table.name() + "-" + UUID.randomUUID());
  }

  @Override
  public Table createTable(Identifier table, Column[] columns, Transform[] partitions, Map<String, String> properties) {
    Map<String, String> result = isManaged(table, properties) ? at(newLocation(table), properties) : properties;
    return super.createTable(table, columns, partitions, result);
  }

  @Override
  public StagedTable stageCreate(Identifier table, StructType schema, Transform[] partitions, Map<String, String> properties) {
    Map<String, String> result = isManaged(table, properties) ? at(newLocation(table), properties) : properties;
    return super.stageCreate(table, schema, partitions, result);
  }

  /** The connector replaces only catalog-managed tables. Delta itself can replace every Delta table. */
  @Override
  public StagedTable stageCreateOrReplace(
      Identifier table, StructType schema, Transform[] partitions, Map<String, String> properties) {
    Identifier existing = byPath(table);
    if (existing == null) {
      return stageCreate(table, schema, partitions, properties);
    }
    return replace(existing, schema, partitions, properties);
  }

  @Override
  public StagedTable stageReplace(
      Identifier table, StructType schema, Transform[] partitions, Map<String, String> properties) {
    Identifier existing = byPath(table);
    if (existing == null) {
      throw MiniLakeCatalog.<RuntimeException>unchecked(new NoSuchTableException(table));
    }
    return replace(existing, schema, partitions, properties);
  }

  private StagedTable replace(
      Identifier existing, StructType schema, Transform[] partitions, Map<String, String> properties) {
    String location = properties.get(TableCatalog.PROP_LOCATION);
    if (location != null && !new Path(location).toUri().getPath().equals(new Path(existing.name()).toUri().getPath())) {
      throw new UnsupportedOperationException(
          "A table cannot move to another LOCATION. Drop it first, and then create it again.");
    }
    Map<String, String> result = new HashMap<>(properties);
    result.remove(TableCatalog.PROP_LOCATION);
    try {
      return delta.stageReplace(existing, schema, partitions, result);
    } catch (NoSuchNamespaceException | NoSuchTableException e) {
      throw MiniLakeCatalog.<RuntimeException>unchecked(e);
    }
  }

  /**
   * The same table, named by its files, or null if there is no such table. With this name, Delta
   * does not look for the table in Spark's own catalog, which does not know it. MiniLake needs no
   * message about the replacement, because it reads the columns from the files.
   */
  private Identifier byPath(Identifier table) {
    try {
      String location = delta.loadTable(table).properties().get(TableCatalog.PROP_LOCATION);
      return Identifier.of(new String[] {"delta"}, location);
    } catch (NoSuchTableException e) {
      return null;
    }
  }

  /** The connector cannot replace a view. Put the old one back if the new one is not possible. */
  @Override
  public View replaceView(Identifier name, View view) {
    View old = loadView(name);
    dropView(name);
    try {
      return createView(name, view);
    } catch (RuntimeException e) {
      createView(name, old);
      throw e;
    }
  }

  /** Spark handles these exceptions, but the Scala class above does not declare them for Java. */
  @SuppressWarnings("unchecked")
  static <E extends Throwable> RuntimeException unchecked(Throwable e) throws E {
    throw (E) e;
  }
}
