package dev.ksree.scheduler;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Validates a workflow graph and returns a topological order (Kahn's algorithm).
 * Pure logic, no DB: it runs before anything is written, so a bad graph never reaches Postgres.
 */
public final class DagValidator {

    /** {@code before} must SUCCEED before {@code after} may start. Matches ["payment","inventory"] in the JSON. */
    public record Edge(String before, String after) {
    }

    private DagValidator() {
    }

    public static List<String> validate(List<String> tasks, List<Edge> edges) {
        if (tasks == null || tasks.isEmpty()) {
            throw new InvalidDagException("workflow must have at least one task");
        }

        // children keeps the order tasks were given in, so the resulting order is deterministic
        Map<String, Set<String>> children = new LinkedHashMap<>();
        Map<String, Integer> inDegree = new HashMap<>();
        for (String t : tasks) {
            if (t == null || t.isBlank()) {
                throw new InvalidDagException("task id must not be blank");
            }
            if (children.putIfAbsent(t, new LinkedHashSet<>()) != null) {
                throw new InvalidDagException("duplicate task id: " + t);
            }
            inDegree.put(t, 0);
        }

        if (edges != null) {
            for (Edge e : edges) {
                if (!children.containsKey(e.before())) {
                    throw new InvalidDagException("dependency refers to unknown task: " + e.before());
                }
                if (!children.containsKey(e.after())) {
                    throw new InvalidDagException("dependency refers to unknown task: " + e.after());
                }
                if (e.before().equals(e.after())) {
                    throw new InvalidDagException("task cannot depend on itself: " + e.before());
                }
                // a repeated edge is harmless; only count it once
                if (children.get(e.before()).add(e.after())) {
                    inDegree.merge(e.after(), 1, Integer::sum);
                }
            }
        }

        Deque<String> ready = new ArrayDeque<>();
        for (String t : tasks) {
            if (inDegree.get(t) == 0) {
                ready.add(t);
            }
        }

        List<String> order = new ArrayList<>();
        while (!ready.isEmpty()) {
            String t = ready.poll();
            order.add(t);
            for (String child : children.get(t)) {
                if (inDegree.merge(child, -1, Integer::sum) == 0) {
                    ready.add(child);
                }
            }
        }

        if (order.size() != tasks.size()) {
            // tasks still with a dependency left are in a cycle or sit downstream of one
            List<String> stuck = tasks.stream().filter(t -> inDegree.get(t) > 0).toList();
            throw new InvalidDagException("cycle detected, involving or blocked by: " + stuck);
        }
        return order;
    }
}
