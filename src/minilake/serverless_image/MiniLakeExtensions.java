package io.minilake;

import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.spark.sql.SparkSessionExtensions;
import org.apache.spark.sql.catalyst.FunctionIdentifier;
import org.apache.spark.sql.catalyst.TableIdentifier;
import org.apache.spark.sql.catalyst.expressions.Expression;
import org.apache.spark.sql.catalyst.expressions.ExpressionInfo;
import org.apache.spark.sql.catalyst.parser.ParameterContext;
import org.apache.spark.sql.catalyst.parser.ParameterHandler;
import org.apache.spark.sql.catalyst.parser.ParseException;
import org.apache.spark.sql.catalyst.parser.ParserInterface;
import org.apache.spark.sql.catalyst.parser.SqlStatementSplitResult;
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.StructType;
import scala.Tuple3;
import scala.collection.immutable.Seq;
import scala.runtime.AbstractFunction1;
import scala.runtime.BoxedUnit;

/**
 * Adds what Databricks has and open source Spark does not: `USE CATALOG name` (Spark writes it `SET
 * CATALOG name`), `ai_query` and Auto Loader. Also refuses SQL that serverless does not have.
 */
public class MiniLakeExtensions extends AbstractFunction1<SparkSessionExtensions, BoxedUnit> {
  @Override
  public BoxedUnit apply(SparkSessionExtensions extensions) {
    extensions.injectParser((session, parser) -> new Parser(parser));
    extensions.injectFunction(
        new Tuple3<>(
            FunctionIdentifier.apply("ai_query"),
            new ExpressionInfo(AiQuery.class.getName(), "ai_query"),
            AiQuery::build));
    // Not a normal resolution rule: those run after Spark looks for a data source with this name.
    extensions.injectHintResolutionRule(AutoLoader::new);
    return BoxedUnit.UNIT;
  }

  private static class Parser implements ParserInterface {
    private static final Pattern USE_CATALOG =
        Pattern.compile("^(\\s*)USE(?=\\s+CATALOG\\s+\\S)", Pattern.CASE_INSENSITIVE);

    private final ParserInterface spark;

    Parser(ParserInterface spark) {
      this.spark = spark;
    }

    /** The two words have the same length, so positions in error messages stay correct. */
    private static String translate(String sql) {
      Matcher match = USE_CATALOG.matcher(sql);
      return match.find() ? match.replaceFirst("$1SET") : sql;
    }

    private static LogicalPlan checked(LogicalPlan statement) {
      Serverless.check(statement);
      return statement;
    }

    @Override
    public LogicalPlan parsePlan(String sql) throws ParseException {
      return checked(spark.parsePlan(translate(sql)));
    }

    /** The parser of Delta ignores the parameters, so put their values in the text before it. */
    @Override
    public LogicalPlan parsePlanWithParameters(String sql, ParameterContext parameters) throws ParseException {
      String statement = translate(sql);
      String filled;
      try {
        filled = ParameterHandler.substituteParameters(statement, parameters)._1();
      } catch (RuntimeException e) {
        if (!(((Throwable) e) instanceof ParseException)) {
          throw e;
        }
        filled = statement; // a statement of Delta, or an error that the next line reports better
      }
      return parsePlan(filled);
    }

    @Override
    public Expression parseExpression(String sql) throws ParseException {
      return spark.parseExpression(sql);
    }

    @Override
    public TableIdentifier parseTableIdentifier(String sql) throws ParseException {
      return spark.parseTableIdentifier(sql);
    }

    @Override
    public FunctionIdentifier parseFunctionIdentifier(String sql) throws ParseException {
      return spark.parseFunctionIdentifier(sql);
    }

    @Override
    public Seq<String> parseMultipartIdentifier(String sql) throws ParseException {
      return spark.parseMultipartIdentifier(sql);
    }

    @Override
    public LogicalPlan parseQuery(String sql) throws ParseException {
      return spark.parseQuery(sql);
    }

    @Override
    public StructType parseRoutineParam(String sql) throws ParseException {
      return spark.parseRoutineParam(sql);
    }

    @Override
    public SqlStatementSplitResult splitStatements(String sql) {
      return spark.splitStatements(sql);
    }

    @Override
    public StructType parseTableSchema(String sql) throws ParseException {
      return spark.parseTableSchema(sql);
    }

    @Override
    public DataType parseDataType(String sql) throws ParseException {
      return spark.parseDataType(sql);
    }
  }
}
