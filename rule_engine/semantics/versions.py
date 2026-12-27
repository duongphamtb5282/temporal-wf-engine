"""Which behaviour a flow version was published with.

A version keeps its number for good, and its runs copy it, so a change in behaviour never
reaches a flow that was published before it.

1. The behaviour of release 0.1.0.
2. Safe undo (AD-33, AD-35). An action whose ``save`` fails is rolled back. A request that can
   change something is written down before it is sent, and is undone unless it certainly had no
   effect. A failed run waits for its running branches before it decides what to undo.
   ``confirm`` settles an uncertain request, an undo is repeated for a day, and nothing is undone
   after a ``no_return`` step. Each step with an effect must declare how it is undone.
   A signal that was saved after the deadline of its wait does not count for that wait.

One thing changed for every version, because it was a mistake: an action that lets an error of the
engine itself escape has crashed (``ACTION_CRASHED``).

Only code that knows a number can run it. After raising ``LATEST``, publish nothing until every
web process and worker runs the new release."""

SAFE_UNDO = 2

LATEST = SAFE_UNDO
