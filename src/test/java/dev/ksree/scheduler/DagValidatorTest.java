package dev.ksree.scheduler;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.ksree.scheduler.DagValidator.Edge;
import java.util.List;
import org.junit.jupiter.api.Test;

/** Plain unit tests: no Spring, no database. */
class DagValidatorTest {

    @Test
    void diamondGraphIsOrderedSoEveryDependencyComesFirst() {
        List<String> tasks = List.of("payment", "inventory", "notification", "shipping");
        List<Edge> edges = List.of(
                new Edge("payment", "inventory"),
                new Edge("payment", "notification"),
                new Edge("inventory", "shipping"),
                new Edge("notification", "shipping"));

        List<String> order = DagValidator.validate(tasks, edges);

        assertThat(order).containsExactlyInAnyOrderElementsOf(tasks);
        for (Edge e : edges) {
            assertThat(order.indexOf(e.before())).isLessThan(order.indexOf(e.after()));
        }
    }

    @Test
    void independentTasksAreAllReturned() {
        assertThat(DagValidator.validate(List.of("a", "b", "c"), List.of()))
                .containsExactly("a", "b", "c");
    }

    @Test
    void cycleIsRejected() {
        List<String> tasks = List.of("a", "b", "c");
        List<Edge> edges = List.of(new Edge("a", "b"), new Edge("b", "c"), new Edge("c", "a"));

        assertThatThrownBy(() -> DagValidator.validate(tasks, edges))
                .isInstanceOf(InvalidDagException.class)
                .hasMessageContaining("cycle");
    }

    @Test
    void cycleHiddenBehindAValidPrefixIsStillRejected() {
        List<String> tasks = List.of("start", "a", "b");
        List<Edge> edges = List.of(new Edge("start", "a"), new Edge("a", "b"), new Edge("b", "a"));

        assertThatThrownBy(() -> DagValidator.validate(tasks, edges))
                .isInstanceOf(InvalidDagException.class)
                .hasMessageContaining("cycle");
    }

    @Test
    void selfDependencyIsRejected() {
        assertThatThrownBy(() -> DagValidator.validate(List.of("a"), List.of(new Edge("a", "a"))))
                .isInstanceOf(InvalidDagException.class)
                .hasMessageContaining("itself");
    }

    @Test
    void dependencyOnUnknownTaskIsRejected() {
        assertThatThrownBy(() -> DagValidator.validate(List.of("a"), List.of(new Edge("a", "ghost"))))
                .isInstanceOf(InvalidDagException.class)
                .hasMessageContaining("ghost");
    }

    @Test
    void duplicateTaskIdIsRejected() {
        assertThatThrownBy(() -> DagValidator.validate(List.of("a", "a"), List.of()))
                .isInstanceOf(InvalidDagException.class)
                .hasMessageContaining("duplicate");
    }

    @Test
    void emptyWorkflowIsRejected() {
        assertThatThrownBy(() -> DagValidator.validate(List.of(), List.of()))
                .isInstanceOf(InvalidDagException.class);
    }

    @Test
    void repeatedEdgeDoesNotBreakOrdering() {
        List<String> order = DagValidator.validate(
                List.of("a", "b"), List.of(new Edge("a", "b"), new Edge("a", "b")));
        assertThat(order).containsExactly("a", "b");
    }
}
