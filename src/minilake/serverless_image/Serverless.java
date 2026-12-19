package io.minilake;

import java.util.Set;
import org.apache.spark.sql.catalyst.analysis.GlobalTempView$;
import org.apache.spark.sql.catalyst.plans.logical.CacheTable;
import org.apache.spark.sql.catalyst.plans.logical.CacheTableAsSelect;
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan;
import org.apache.spark.sql.catalyst.plans.logical.RefreshTable;
import org.apache.spark.sql.catalyst.plans.logical.UncacheTable;
import org.apache.spark.sql.execution.command.ClearCacheCommand$;
import org.apache.spark.sql.execution.command.CreateViewCommand;
import org.apache.spark.sql.execution.command.SetCommand;

/**
 * What Databricks does not allow on serverless compute. Code that uses it would run here and then
 * fail there, so it gets the same error here. MINILAKE_SERVERLESS_STRICT=0 turns this off.
 */
final class Serverless {
  static final boolean STRICT = !"0".equals(System.getenv("MINILAKE_SERVERLESS_STRICT"));
  static final int VERSION = version();

  private static final Set<String> SETTINGS =
      Set.of(
          "spark.databricks.execution.timeout",
          "spark.sql.ansi.enabled",
          "spark.sql.files.maxpartitionbytes",
          "spark.sql.legacy.timeparserpolicy",
          "spark.sql.session.timezone",
          "spark.sql.shuffle.partitions");

  private Serverless() {}

  private static int version() {
    String version = System.getenv("MINILAKE_ENVIRONMENT_VERSION");
    return version == null ? 0 : Integer.parseInt(version);
  }

  static boolean isAvailable(String setting) {
    // Only the settings of Spark. A program can keep its own ones.
    return !setting.startsWith("spark.") || SETTINGS.contains(setting.toLowerCase(java.util.Locale.ROOT));
  }

  static String settingNotAvailable(String setting) {
    return hint("[CONFIG_NOT_AVAILABLE] Configuration " + setting + " is not available. SQLSTATE: 42K0I");
  }

  static String notSupported(String feature) {
    return hint("[NOT_SUPPORTED_WITH_SERVERLESS] " + feature + " is not supported on serverless compute. SQLSTATE: 0A000");
  }

  static String triggerNotSupported(String trigger) {
    return hint(
        "[INFINITE_STREAMING_TRIGGER_NOT_SUPPORTED] Trigger type " + trigger + " is not supported for this cluster type. "
            + "Use a different trigger type, for example AvailableNow or Once. SQLSTATE: 0A000");
  }

  private static String hint(String message) {
    return message + " (MINILAKE_SERVERLESS_STRICT=0 allows it in MiniLake.)";
  }

  /** Stop a SQL statement that Databricks does not allow. */
  static void check(LogicalPlan statement) {
    if (!STRICT) {
      return;
    }
    String feature = null;
    if (statement instanceof CacheTable || statement instanceof CacheTableAsSelect) {
      feature = "CACHE TABLE";
    } else if (statement instanceof UncacheTable) {
      feature = "UNCACHE TABLE";
    } else if (statement == ClearCacheCommand$.MODULE$) {
      feature = "CLEAR CACHE";
    } else if (statement instanceof RefreshTable) {
      feature = "REFRESH TABLE";
    } else if (statement instanceof CreateViewCommand view && view.viewType() == GlobalTempView$.MODULE$) {
      feature = "GLOBAL TEMPORARY VIEW";
    } else if (statement instanceof SetCommand set && set.kv().isDefined() && set.kv().get()._2().isDefined()) {
      String setting = set.kv().get()._1();
      if (!isAvailable(setting)) {
        throw new UnsupportedOperationException(settingNotAvailable(setting));
      }
    }
    if (feature != null) {
      throw new UnsupportedOperationException(notSupported(feature));
    }
  }
}
