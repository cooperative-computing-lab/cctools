#!/bin/sh

# Children that do not load the helper library are only found by polling.
# Tracking them used to modify the process table while iterating over it,
# which aborted the monitor (issue #4548).

. ../../dttools/test/test_runner_common.sh

check_needed()
{
	import_config_val CCTOOLS_OPSYS
	[ "${CCTOOLS_OPSYS}" = LINUX ] || return 1

	return 0
}

prepare()
{
	exit 0
}

run()
{
	# env drops LD_PRELOAD, so the sh it starts forks sleep without telling the monitor.
	../src/resource_monitor -O polled_children -i 1 -- env -u LD_PRELOAD sh -c 'sleep 3 & wait'
	status=$?

	if [ ${status} -ne 0 ]
	then
		echo "resource_monitor exited with status ${status}"
		return 1
	fi

	# env execs sh, so the polled sleep is the second process.
	if ! tr -d ' \n' < polled_children.summary | grep -q '"total_processes":\[[2-9]'
	then
		echo "polled child was not tracked"
		cat polled_children.summary
		return 1
	fi

	return 0
}

clean()
{
	rm -rf polled_children.*
}

dispatch "$@"

# vim: set noexpandtab tabstop=4:
