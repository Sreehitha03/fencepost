package dev.ksree.scheduler.governance;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import org.springframework.stereotype.Component;

/**
 * Dynamic Model Router: evaluates task complexity, latency requirements, and remaining
 * cost budget against a configurable registry of model capabilities and price tiers.
 */
@Component
public class ModelRouter {

    public enum Complexity {
        LOW,
        MEDIUM,
        HIGH
    }

    public record ModelProfile(
            String name,
            Complexity minimumComplexity,
            double costPer1kTokens,
            int maxTokens,
            int typicalLatencyMs) {}

    public record RouteDecision(String model, double estimatedCostUsd, double costPer1kTokens, int maxTokens) {}

    private final Map<String, ModelProfile> models = new ConcurrentHashMap<>();

    public ModelRouter() {
        // Register default industry models across tier spectrum
        registerModel(new ModelProfile("gemini-1.5-flash", Complexity.LOW, 0.0001, 2048, 200));
        registerModel(new ModelProfile("claude-3-5-sonnet", Complexity.MEDIUM, 0.0030, 4096, 600));
        registerModel(new ModelProfile("gpt-4o", Complexity.HIGH, 0.0150, 4096, 1200));
    }

    public void registerModel(ModelProfile profile) {
        models.put(profile.name(), profile);
    }

    public RouteDecision route(Complexity complexity, int estimatedTokens, double maxBudgetUsd) {
        if (estimatedTokens <= 0) {
            throw new IllegalArgumentException("estimatedTokens must be > 0");
        }

        // Filter models that satisfy the requested complexity and fit within the total budget for estimatedTokens
        List<ModelProfile> candidates = new ArrayList<>(models.values());
        candidates.sort(Comparator.comparingDouble(ModelProfile::costPer1kTokens).reversed());

        for (ModelProfile m : candidates) {
            double estimatedCostUsd = estimateCostUsd(m, estimatedTokens);
            if (estimatedCostUsd <= maxBudgetUsd && m.minimumComplexity().ordinal() <= complexity.ordinal()) {
                return new RouteDecision(m.name(), estimatedCostUsd, m.costPer1kTokens(), m.maxTokens());
            }
        }

        // Fallback to the lowest-cost available candidate if within budget
        ModelProfile lowestCost = models.values().stream()
                .min(Comparator.comparingDouble(ModelProfile::costPer1kTokens))
                .orElse(new ModelProfile("gemini-1.5-flash", Complexity.LOW, 0.0001, 2048, 200));

        double lowestEstimatedCost = estimateCostUsd(lowestCost, estimatedTokens);
        if (lowestEstimatedCost <= maxBudgetUsd) {
            return new RouteDecision(lowestCost.name(), lowestEstimatedCost, lowestCost.costPer1kTokens(), lowestCost.maxTokens());
        }

        throw new BudgetService.BudgetExceededException(
                String.format("No model available within budget cap: $%.6f for %d tokens (cheapest is %s at $%.6f)",
                        maxBudgetUsd, estimatedTokens, lowestCost.name(), lowestEstimatedCost));
    }

    private static double estimateCostUsd(ModelProfile profile, int estimatedTokens) {
        return (estimatedTokens / 1000.0) * profile.costPer1kTokens();
    }
}
