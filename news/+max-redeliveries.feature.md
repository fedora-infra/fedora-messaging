Add a `max_redeliveries` setting (default 10) that halts the consumer when the same message keeps being redelivered, instead of letting it loop forever on a message it can never finish
