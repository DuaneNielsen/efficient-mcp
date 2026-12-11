# Framework reference

## What the framework gives an application

See the [area-by-area developer and test guides](../README.md#what-the-framework-gives-an-application).

## Testing and distribution

Run a compiled service with [BinaryTestServer](TESTER.md#2-servers-and-databases). To verify that
a behavior check detects an incorrect handler result, run the [example negative control](TESTER.md#10-faults-and-negative-controls).

Applications consume the Rust crates through [Cargo](../README.md#build-your-own-service).
Building and distributing the application binary, generating client SDKs, and qualifying or
bundling external tools are responsibilities of the application project.
