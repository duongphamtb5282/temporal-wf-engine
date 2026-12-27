"""What a flow means, apart from how it is run.

Everything here is a function of its arguments, so every runtime gets the same answer and can
ask again later. Nothing here may import Django, settings, the clock or ``random``, directly
or through another module; ``tests/test_semantics.py`` checks it."""
