package lab.insight;

import lab.insight.aggregator.AggregatorMain;
import lab.insight.generator.GeneratorMain;
import lab.insight.verify.VerifyMain;

public final class Main {
    public static void main(String[] args) throws Exception {
        String mode = args.length > 0 ? args[0] : "generator";
        switch (mode) {
            case "generator" -> GeneratorMain.main(args);
            case "aggregator" -> AggregatorMain.main(args);
            case "verify" -> System.exit(VerifyMain.run());
            default -> {
                System.err.println("usage: generator | aggregator | verify");
                System.exit(2);
            }
        }
    }
}
