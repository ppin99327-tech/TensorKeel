"""Independent normalized hardware alert admission. No BMC writes, resets or speculative repair."""
FAULTS={
 "gpu_lost":("critical",{"gpu"}),"gpu_ecc_uncorrectable":("critical",{"gpu"}),
 "gpu_xid_critical":("critical",{"gpu"}),"gpu_thermal_critical":("critical",{"gpu"}),
 "gpu_temperature_warning":("warning",{"gpu"}),"gpu_ecc_correctable":("warning",{"gpu"}),
 "node_unreachable":("critical",{"node"}),"host_memory_uncorrectable":("critical",{"node"}),
 "host_memory_pressure":("warning",{"node"}),"host_cpu_machine_check":("critical",{"node"}),
 "psu_redundancy_lost":("warning",{"node","power_domain"}),
 "power_lost":("critical",{"node","power_domain"}),
 "rack_network_down":("critical",{"rack"}),"network_partition":("critical",{"node","rack"}),
 "storage_unavailable":("warning",{"node","rack"})
}
def validate_fault(scope,code):
    if code not in FAULTS or scope not in FAULTS[code][1]:raise ValueError("unsupported hardware fault / scope")
    return FAULTS[code][0]
