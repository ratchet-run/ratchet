import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.StandardCopyOption;
import java.nio.file.spi.FileSystemProvider;
import java.security.DigestInputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.jar.JarFile;
import java.util.zip.ZipFile;

/** Repeats both manifest reads javac makes when it opens a class path jar. */
public class CheckJarManifests {
  private static final FileSystemProvider ZIP =
      FileSystemProvider.installedProviders().stream()
          .filter(provider -> provider.getScheme().equals("jar"))
          .findFirst()
          .orElseThrow();

  public static void main(String[] args) throws IOException, NoSuchAlgorithmException {
    int release = 0;
    Path report = null;
    Path evidence = null;
    List<Path> inputs = new ArrayList<>();
    for (int i = 0; i < args.length; i++) {
      String arg = args[i];
      if (arg.startsWith("--") && i + 1 == args.length) {
        usage();
      }
      switch (arg) {
        case "--release" -> release = parseRelease(args[++i]);
        case "--report" -> report = Path.of(args[++i]);
        case "--evidence" -> evidence = Path.of(args[++i]);
        default -> {
          Path path = Path.of(arg).toAbsolutePath().normalize();
          if (arg.startsWith("--") || !(Files.isDirectory(path) || isJar(path))) {
            usage();
          }
          inputs.add(path);
        }
      }
    }
    if (release < 1 || report == null || evidence == null || inputs.isEmpty()) {
      usage();
    }

    var env = Map.of("zipinfo-time", "false", "multi-release", Integer.toString(release));
    int count = 0;
    int damaged = 0;
    Files.createDirectories(report.toAbsolutePath().getParent());
    try (var writer = Files.newBufferedWriter(report)) {
      for (Path input : inputs) {
        for (Path path : jars(input)) {
          count++;
          if (readsCleanly(path, env)) {
            continue;
          }
          damaged++;
          Path copy = evidence.resolve(input.getFileName()).resolve(input.relativize(path));
          Files.createDirectories(copy.getParent());
          Files.copy(path, copy, StandardCopyOption.REPLACE_EXISTING);
          if (path.toString().contains("\n")) {
            throw new IOException("Cannot report a jar path containing a newline");
          }
          writer.write(path.toString());
          writer.newLine();
        }
      }
    }
    System.out.printf("Checked %d jars: %d damaged.%n", count, damaged);
    System.exit(damaged == 0 ? 0 : 3);
  }

  private static void usage() {
    System.err.println(
        "Usage: java CheckJarManifests.java --release N --report FILE --evidence DIR <dir-or-jar>...");
    System.exit(2);
  }

  private static int parseRelease(String value) {
    try {
      return Integer.parseInt(value);
    } catch (NumberFormatException e) {
      return 0;
    }
  }

  private static List<Path> jars(Path input) throws IOException {
    try (var paths = Files.walk(input)) {
      return paths.filter(CheckJarManifests::isJar).toList();
    }
  }

  private static boolean isJar(Path path) {
    return path.toString().endsWith(".jar") && Files.isRegularFile(path);
  }

  private static boolean readsCleanly(Path path, Map<String, String> env)
      throws IOException, NoSuchAlgorithmException {
    List<String> failures = new ArrayList<>();
    try (JarFile jar = new JarFile(path.toFile())) {
      jar.getManifest();
    } catch (IOException | RuntimeException e) {
      failures.add("JarFile.getManifest(): " + e);
    }
    try (var fs = ZIP.newFileSystem(path, env)) {
      for (Path root : fs.getRootDirectories()) {
        Files.walkFileTree(root, new SimpleFileVisitor<>() {});
      }
    } catch (IOException | RuntimeException e) {
      failures.add("Zip file system (release " + env.get("multi-release") + "): " + e);
    }
    if (failures.isEmpty()) {
      return true;
    }

    System.out.println("DAMAGED " + path);
    System.out.println("  Size: " + Files.size(path));
    System.out.println("  Last modified: " + Files.getLastModifiedTime(path));
    System.out.println("  SHA-256: " + sha256(path));
    failures.forEach(failure -> System.out.println("  " + failure));
    System.out.println("  " + JarFile.MANIFEST_NAME + ": " + manifestPrefix(path));
    return false;
  }

  private static String sha256(Path path) throws IOException, NoSuchAlgorithmException {
    var digest = MessageDigest.getInstance("SHA-256");
    try (var in = new DigestInputStream(Files.newInputStream(path), digest)) {
      in.transferTo(OutputStream.nullOutputStream());
    }
    return HexFormat.of().formatHex(digest.digest());
  }

  private static String manifestPrefix(Path path) {
    try (var zip = new ZipFile(path.toFile())) {
      var entry = zip.getEntry(JarFile.MANIFEST_NAME);
      if (entry == null) {
        return "missing";
      }
      var prefix = new StringBuilder();
      try (var in = zip.getInputStream(entry)) {
        for (byte b : in.readNBytes(64)) {
          if (b >= 32 && b <= 126) {
            prefix.append((char) b);
          } else {
            prefix.append("\\x").append(HexFormat.of().toHexDigits(b));
          }
        }
      }
      return prefix.toString();
    } catch (IOException | RuntimeException e) {
      return "cannot read: " + e;
    }
  }
}
