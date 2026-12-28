"""Import a module of a snapshot first, in a fresh interpreter, and then hand the walk of its imports to ``tests/fast/import_probe_walk.py``.

Run as a program: ``python -I -S -B -W error::SyntaxWarning tests/fast/import_probe.py <snapshot> <module file> <search path entry>...``. Python starts with
no site and no project path; this program then imports nothing from any path before the staged code: it puts the snapshot first on the import path,
the given entries (Python's own library and the installed packages) after it, and imports the module, so a staged module that shadows a name is what
Python loads. Only then does it load the walk from beside this file, with the import path held to the given entries while the walk's own modules load.
The caller refuses a staged top-level module named like a standard module before this program runs, so the modules that Python loads at its start
(the codecs, ``warnings`` and ``linecache``) cannot hide one. Anything that the imported code prints is dropped.
"""

import sys


def main(arguments: list[str]) -> int:
    """Import the module file ``arguments[1]`` of the snapshot ``arguments[0]`` with the search entries ``arguments[2:]`` after it, then run the walk."""
    import _io

    tree, start, *search = arguments
    output, sink = sys.stdout, _io.StringIO()
    sys.stdout = sys.stderr = sink
    sys.path[:] = [tree, *search]
    sys.dont_write_bytecode = True
    name = ".".join(start.removesuffix(".py").split("/")).removesuffix(".__init__")
    failure: BaseException | None = None
    try:
        __import__(name)
    except (Exception, SystemExit) as error:
        failure = error
    sys.path[:] = search
    from importlib import util

    spec = util.spec_from_file_location("import_probe_walk", f"{sys.argv[0].rpartition('/')[0]}/import_probe_walk.py")
    if spec is None or spec.loader is None:
        output.write('{"refused": "tests/fast/import_probe_walk.py: the walk does not load"}')
        return 0
    walk = util.module_from_spec(spec)
    sys.modules["import_probe_walk"] = walk
    spec.loader.exec_module(walk)
    sys.path[:] = [tree, *search]
    return int(walk.main(tree, start, failure, output))


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
