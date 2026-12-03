# Etapa 1: compilare cu SDK-ul .NET
FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src
COPY Sync/Sync.csproj Sync/
RUN dotnet restore Sync/Sync.csproj
COPY Sync/ Sync/
RUN dotnet publish Sync/Sync.csproj -c Release -o /app --no-restore

# Etapa 2: imagine mică doar cu runtime-ul; ascultă pe portul 8080
FROM mcr.microsoft.com/dotnet/aspnet:10.0
WORKDIR /app
COPY --from=build /app .
ENTRYPOINT ["dotnet", "Sync.dll"]
