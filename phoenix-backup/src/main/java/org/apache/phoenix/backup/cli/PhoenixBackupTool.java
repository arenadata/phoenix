/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.phoenix.backup.cli;

import java.io.IOException;
import java.io.PrintStream;
import java.io.UncheckedIOException;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;
import org.apache.phoenix.backup.error.BackupErrorCode;
import org.apache.phoenix.backup.error.BackupException;
import org.apache.phoenix.backup.storage.BackupIds;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.phoenix.thirdparty.org.apache.commons.cli.CommandLine;
import org.apache.phoenix.thirdparty.org.apache.commons.cli.DefaultParser;
import org.apache.phoenix.thirdparty.org.apache.commons.cli.Options;
import org.apache.phoenix.thirdparty.org.apache.commons.cli.ParseException;
import org.apache.phoenix.thirdparty.org.apache.commons.cli.help.HelpFormatter;
import org.apache.phoenix.thirdparty.org.apache.commons.cli.help.TextHelpAppendable;

/**
 * The {@code phoenix-backup} command line tool: phoenix-backup <command> [options]. The cluster
 * comes from hbase-site.xml on the classpath, Hadoop generic options (-D name=value) go before the
 * command.
 */
public class PhoenixBackupTool extends Configured implements Tool {

  private static final Logger LOG = LoggerFactory.getLogger(PhoenixBackupTool.class);

  private static final String NAME = "phoenix-backup";
  private static final int HELP_WIDTH = 100;
  private static final String EXIT_CODES = "Exit codes: 0 OK, " + "1 usage, 2 unsupported object or"
    + " precondition failed, 3 conflict, 4 permission denied, 5 incompatible version, 6 backup not"
    + " found or corrupt, 7 verification failed, 8 partial (something left behind), 9 internal.";

  private final Map<String, BaseCommand> commands;

  private final PrintStream out;
  private final PrintStream err;

  public PhoenixBackupTool() {
    this(System.out, System.err);
  }

  public PhoenixBackupTool(PrintStream out, PrintStream err) {
    this.out = out;
    this.err = err;
    this.commands = Stream
      .of(new BackupCommand(), new CloneCommand(), new RestoreCommand(), new StatusCommand(),
        new ResumeCommand(), new VerifyCommand(), new ListCommand(), new DescribeCommand())
      .collect(Collectors.toMap(BaseCommand::name, Function.identity(), (a, b) -> {
        throw new IllegalStateException("two commands named " + a.name());
      }, LinkedHashMap::new));
  }

  @Override
  public int run(String[] args) {
    if (args.length == 0) {
      usage(err);
      return BackupErrorCode.USAGE.exitCode();
    }

    if (isHelp(args[0]) || "help".equals(args[0])) {
      usage(out);
      return 0;
    }

    BaseCommand command = commands.get(args[0]);
    if (command == null) {
      err.println("Unknown command: " + args[0]);
      usage(err);
      return BackupErrorCode.USAGE.exitCode();
    }

    String[] commandArgs = Arrays.copyOfRange(args, 1, args.length);
    Options options = command.allOptions();
    for (String arg : commandArgs) {
      if (isHelp(arg)) {
        help(command, options, out);
        return 0;
      }
    }
    CommandLine cmd;
    try {
      cmd = parse(options, commandArgs);
    } catch (ParseException e) {
      err.println(e.getMessage());
      help(command, options, err);
      return BackupErrorCode.USAGE.exitCode();
    }
    if (!cmd.getArgList().isEmpty()) {
      err.println("Unexpected arguments: " + String.join(" ", cmd.getArgList()));
      help(command, options, err);
      return BackupErrorCode.USAGE.exitCode();
    }
    Output output = new Output(out, err, cmd.hasOption(BaseCommand.JSON));
    output.begin(command.name(),
      command instanceof StatusCommand || command instanceof ResumeCommand
        ? cmd.getOptionValue("operation")
        : BackupIds.newOperationId());
    try {
      return command.execute(cmd, getConf(), output);
    } catch (BackupException e) {
      LOG.debug("Operation {} failed", output.operationId(), e);
      return output.error(e);
    } catch (Throwable t) {
      LOG.error("Operation {} failed", output.operationId(), t);
      return output.error(new BackupException(BackupErrorCode.INTERNAL, null, t.toString(),
        "see the log for the stack trace of operation " + output.operationId(), t));
    }
  }

  static CommandLine parse(Options options, String[] args) throws ParseException {
    return DefaultParser.builder().setStripLeadingAndTrailingQuotes(false).get().parse(options,
      args);
  }

  private static boolean isHelp(String arg) {
    return "-h".equals(arg) || "--help".equals(arg);
  }

  private void usage(PrintStream out) {
    out.println("usage: " + NAME + " [-D name=value ...] <command> [options]");
    out.println();
    out.println("Commands:");
    for (BaseCommand c : commands.values()) {
      out.printf("  %-10s%s%n", c.name(), c.description());
    }
    out.println();
    out.println("Run '" + NAME + " <command> --help' for the options of a command.");
    out.println(EXIT_CODES);
    out.flush();
  }

  private static void help(BaseCommand command, Options options, PrintStream out) {
    TextHelpAppendable appendable = new TextHelpAppendable(out);
    appendable.setMaxWidth(HELP_WIDTH);
    appendable.setLeftPad(0);
    HelpFormatter formatter = HelpFormatter.builder().setHelpAppendable(appendable)
      .setShowSince(false).setComparator((a, b) -> 0).get();
    formatter.setSyntaxPrefix("usage:");
    try {
      formatter.printHelp(NAME + " " + command.name() + " [options]", command.description(),
        options, EXIT_CODES, false);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    out.flush();
  }

  public static void main(String[] args) throws Exception {
    System.exit(ToolRunner.run(HBaseConfiguration.create(), new PhoenixBackupTool(), args));
  }
}
