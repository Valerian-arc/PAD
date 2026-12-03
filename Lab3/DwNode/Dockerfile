# Etapa 1: compilare cu SDK-ul .NET
FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src
COPY DwNode/DwNode.csproj DwNode/
RUN dotnet restore DwNode/DwNode.csproj
COPY DwNode/ DwNode/
RUN dotnet publish DwNode/DwNode.csproj -c Release -o /app --no-restore

# Etapa 2: imagine mică doar cu runtime-ul; ascultă pe portul 8080
FROM mcr.microsoft.com/dotnet/aspnet:10.0
WORKDIR /app
COPY --from=build /app .
ENTRYPOINT ["dotnet", "DwNode.dll"]
