- Every file should have a well typed Error Module using. All the exceptions inside that module should only use a
  variant of this error enum and all the public APIs of this module should return a Result of this error enum.
- This will cascade. An upper module will then have one variant for capturing errors of its lower module and so on