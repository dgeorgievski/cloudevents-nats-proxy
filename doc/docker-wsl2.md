 Docker setup on WSL2
 -------------------------------


# Iptables
 
Fall bacl to legacy iptables
```sh
update-alternatives --set iptables /usr/sbin/iptables-legacy
update-alternatives --set ip6tables /usr/sbin/ip6tables-legacy
```

# Docker service
```sh
service docker start
service docker status
```

